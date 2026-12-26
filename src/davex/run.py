"""
  Dave Skura, Dec,2022

  A menu for exploring a Postgres or MySQL database.
"""
import logging
import sys

import readchar

from davex import SimpleAnalysis, supported_types
from davex.cache import as_text, cache_table, clean_prefix, empty_cache, open_cache, open_database, quote_name, quote_text
from davex.cache_chart_counts import chart_counts, chart_percent
from davex.MySQLTableAnalysis import runner as MySQL_runner
from davex.PostgresTableAnalysis import runner as Postgres_runner

def main():
	logging.basicConfig(level=logging.INFO)
	selected_schema = ''
	selected_table = ''
	sqlite = open_cache()
	db, dbtype, cache_prefix = cacheinstancemgr(sqlite).ask_for_instance()

	try:
		while True:
			showmenu(dbtype.name,cache_prefix,selected_schema,selected_table)
			selectchar = readchar.readchar().lower()

			try:
				if selectchar == '0':
					selected_schema, selected_table = Show_cache(sqlite,cache_prefix)

				elif selectchar in ('1','2'):
					selected_table = ''
					selected_schema = Show_ListSelectSchemas(db,sqlite,cache_prefix,dbtype,selectchar == '2')

				elif selectchar in ('3','4'):
					selected_schema, selected_table = Show_ListSelectTables(db,sqlite,cache_prefix,dbtype,selected_schema,selectchar == '4')

				elif selectchar == '5':
					SimpleAnalysis.runner(dbtype,cache_prefix,selected_schema,db,sqlite)

				elif selectchar in ('6','7','8'):
					if selected_table == '':
						print('Select a table first')
					elif selectchar == '6':
						BuildShow_tableprofile(db,sqlite,cache_prefix,dbtype,selected_schema,selected_table)
					elif selectchar == '7':
						chart_counts(sqlite,cache_prefix,selected_schema,selected_table)
					else:
						chart_percent(sqlite,cache_prefix,selected_schema,selected_table)

				elif selectchar == 'x':
					empty_cache(sqlite,cache_prefix)
					print('Emptied the cache for ' + cache_prefix[:-1])

				else:
					break

			except Exception as e: # a failed query should not end the menu
				print(str(e))
				if dbtype == supported_types.dbtype.Postgres and db.dbconn:
					db.dbconn.rollback()
	finally:
		sqlite.close()
		db.close()

def pick_from(headings,rows):
	"""Show numbered rows, and return the one the user picks, or None."""
	if len(rows) == 0:
		print('Nothing to show')
		return None

	print('\t'.join(['nbr'] + headings))
	for nbr, row in enumerate(rows,1):
		print('\t'.join([str(nbr)] + [as_text(val) for val in row]))

	if len(rows) < 10:
		print('select (nbr):')
		answer = readchar.readchar()
	else:
		answer = input('select (nbr): ')

	answer = answer.strip()
	if answer.isascii() and answer.isdigit() and 1 <= int(answer) <= len(rows):
		return rows[int(answer)-1]
	return None

class cacheinstancemgr():
	"""The list of databases that have been analyzed, by name.  Connection details are saved separately."""
	def __init__(self,sqlite):
		self.sqlite = sqlite
		self.instance_tablename = 'cache_instances'

	def checkinstancetable(self):
		self.sqlite.execute('CREATE TABLE IF NOT EXISTS ' + self.instance_tablename + ' (dbtype integer, databasetype text, instance_name text)')

	def add_instance(self,dbtype,instance_name):
		self.checkinstancetable()
		self.remove_instance(instance_name)
		self.sqlite.execute('INSERT INTO ' + self.instance_tablename + '(dbtype,databasetype,instance_name) VALUES (?,?,?)',(dbtype.value,dbtype.name,instance_name))

	def remove_instance(self,instance_name):
		self.sqlite.execute('DELETE FROM ' + self.instance_tablename + ' WHERE instance_name = ?',(instance_name,))

	def ask_for_instance(self):
		"""Return (open database connection, its type, cache prefix) for the database the user picks or adds."""
		self.checkinstancetable()
		rows = [('New Instance','','')]
		rows += list(self.sqlite.query('SELECT instance_name,databasetype,dbtype FROM ' + self.instance_tablename + ' ORDER BY instance_name'))

		picked = rows[0]
		if len(rows) > 1:
			picked = pick_from(['instance_name','type'],[row[:2] for row in rows])
			if picked is None:
				sys.exit(0)
			picked = [row for row in rows if row[:2] == picked][0]

		if picked == rows[0]:
			print('Give this database a name in the cache')
			cache_instance = (input('cache table prefix: ') or 'Demo').rstrip('_') or 'Demo'
			dbtype = supported_types.ask_for_dbtype()
		else:
			cache_instance = picked[0]
			dbtype = supported_types.dbtype(int(picked[2]))

		db = open_database(dbtype,cache_instance)
		print(dbtype.name + ':' + as_text(db.queryone('SELECT VERSION()')))
		self.add_instance(dbtype,cache_instance) # only once it has connected

		return db, dbtype, clean_prefix(cache_instance)

def showmenu(dbname,cache_prefix='',selected_schema='',selected_table=''):
	database_ref = '.'.join([name for name in (dbname,selected_schema,selected_table) if name != ''])

	print('')
	print(database_ref + (' on ' + cache_prefix[:-1] if cache_prefix != '' else '') + ' :')
	print('0. Show local cache')
	print('1. List/Select schemas in ' + dbname)
	print('2. List/Select schemas counts ')
	print('3. List/Select tables in ' + database_ref)
	print('4. List/Select tables with row counts ')
	print('5. Count tables, store in cache.')
	if selected_table != '':
		print('6. Show table details for ' + database_ref)
		print('7. Graph distinct value counts by field for ' + database_ref)
		print('8. Graph percent (%) distinct value counts/total rows by field for ' + database_ref)

	print('x. Empty local cache')
	print('Any other key to exit')

def BuildShow_tableprofile(db,cache_db,cache_prefix,databasetype,selected_schema,selected_table):
	"""Show what is known about a table, analyzing it first if that hasn't been done."""
	metrics_table = cache_table(cache_db,cache_prefix,'table_metrics')
	comments_table = cache_table(cache_db,cache_prefix,'table_comments')
	where = ' WHERE schema_name = ? and table_name = ?'
	this_table = (selected_schema,selected_table)

	if cache_db.queryone('SELECT COUNT(*) FROM ' + metrics_table + where,this_table) == 0:
		analyze = MySQL_runner if databasetype == supported_types.dbtype.MySQL else Postgres_runner
		analyze(cache_prefix,selected_schema,selected_table,db,cache_db)

	fields = list(cache_db.query('SELECT field_name,sample_data,distinct_values,indexes,field_comments FROM ' + metrics_table + where + ' ORDER BY rowid',this_table))
	for row_counts, table_comments in cache_db.query('SELECT row_counts,table_comments FROM ' + comments_table + where,this_table):
		print('Table: ',selected_schema + '.' + selected_table)
		print('  ',str(len(fields)),' Columns.')
		print('  ',str(row_counts),' Rows.')
		print('  ',table_comments,'\n')

	for field_name, sample_data, distinct_values, indexes, field_comments in fields:
		print('field name: ',field_name)
		print('Sample data: ',sample_data)
		print('Count of distinct values: ',distinct_values)
		print('Indexes: ',indexes)
		print('DDL/Field comments: ',field_comments,'\n')

def Show_cache(cache_db,cache_prefix):
	"""Pick a cache table to show, then a row in it.  Returns the row's schema and table."""
	print('Local cache')
	tables = [row for row in cache_db.query("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
		if row[0].lower().startswith(cache_prefix.lower())]
	picked = pick_from(['name'],tables)
	if picked is None:
		return '', ''

	data = cache_db.query('SELECT * FROM ' + quote_name(picked[0]))
	columns = [name.lower() for name in data.column_names]
	rows = list(data)
	if 'counts' in columns:
		rows.sort(key=lambda row: row[columns.index('counts')])

	print(picked[0] + ':')
	row = pick_from(data.column_names,rows)
	if row is None:
		return '', ''

	details = dict(zip(columns,row))
	selected_schema = details.get('table_schema') or details.get('schema_name') or ''
	selected_table = details.get('table_name') or ''
	print('.'.join([name for name in (selected_schema,selected_table) if name != '']) + ' selected.')
	return selected_schema, selected_table

def Show_ListSelectTables(db,cache_db,cache_prefix,databasetype,suggested_schema,usecache=False):
	"""Pick a table, from the saved counts or from the database.  Returns its schema and name."""
	if usecache:
		sql = 'SELECT table_schema,table_name,counts FROM ' + cache_table(cache_db,cache_prefix,'table_counts')
		params = ()
		if suggested_schema != '':
			sql += ' WHERE table_schema = ?'
			params = (suggested_schema,)
		rows = list(cache_db.query(sql + ' ORDER BY counts,table_schema,table_name',params))
		if len(rows) == 0:
			print('There are no counts yet.  Try 5. Count tables first')
			return suggested_schema, ''
		picked = pick_from(['table_schema','table_name','counts'],rows)
	else:
		sql = 'SELECT table_schema,table_name FROM information_schema.tables WHERE table_schema '
		if suggested_schema != '':
			sql += '= ' + quote_text(suggested_schema,databasetype)
		else:
			sql += 'not in ' + SimpleAnalysis.SYSTEM_SCHEMAS[databasetype]
		picked = pick_from(['table_schema','table_name'],list(db.query(sql + ' ORDER BY table_schema,table_name')))

	if picked is None:
		return suggested_schema, ''

	selected_schema, selected_table = as_text(picked[0]), as_text(picked[1])
	print(selected_schema + '.' + selected_table + ' selected.')
	return selected_schema, selected_table

def Show_ListSelectSchemas(db,cache_db,cache_prefix,databasetype,usecache=False):
	"""Pick a schema, from the saved counts or from the database."""
	if usecache:
		rows = list(cache_db.query('SELECT table_schema,counts FROM ' + cache_table(cache_db,cache_prefix,'schemas') + ' ORDER BY table_schema'))
		if len(rows) == 0:
			print('There are no counts yet.  Try 5. Count tables first')
			return ''
		picked = pick_from(['table_schema','counts'],rows)
	else:
		picked = pick_from(['table_schema'],list(db.query('SELECT DISTINCT table_schema FROM information_schema.tables WHERE table_schema not in ' +
			SimpleAnalysis.SYSTEM_SCHEMAS[databasetype] + ' ORDER BY table_schema')))

	if picked is None:
		return ''

	print('You selected ' + as_text(picked[0]))
	return as_text(picked[0])

if __name__ == '__main__':
	main()
