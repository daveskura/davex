"""
  Dave Skura

	Connect to Postgres or MySQL
	Connect to local sqlite_db
	read tables and rowcounts by schema/table
	load into sqlite_db
"""
import logging
import sys

from davex import supported_types
from davex.cache import as_text, cache_table, clean_prefix, open_cache, open_database, quote_name, quote_text

SYSTEM_SCHEMAS = {
	supported_types.dbtype.Postgres: "('pg_catalog','information_schema')",
	supported_types.dbtype.MySQL: "('performance_schema','sys','information_schema')"
}

class runner():
	def __init__(self,databasetype=supported_types.dbtype.nodb,pcache_prefix='',schemaname='',db=None,sqlite=None):
		"""Count the tables in each schema and the rows in each table.  Pass db to use a connection that is already open."""
		if databasetype == supported_types.dbtype.nodb:
			databasetype = supported_types.ask_for_dbtype()
			if pcache_prefix == '':
				pcache_prefix = input('Name of this database in the cache (Demo): ') or 'Demo'

		self.sqlite = sqlite or open_cache()
		self.db = db or open_database(databasetype,clean_prefix(pcache_prefix)[:-1])
		try:
			where = ' WHERE table_schema not in ' + SYSTEM_SCHEMAS[databasetype]
			if schemaname != '':
				where = ' WHERE table_schema = ' + quote_text(schemaname,databasetype)

			logging.info('Querying ' + databasetype.name + ' for schema counts ')
			schema_counts = self.db.query('SELECT table_schema, count(*) as counts FROM information_schema.tables' + where + ' GROUP BY table_schema ORDER BY table_schema')

			logging.info('Querying ' + databasetype.name + ' for table counts ')
			if databasetype == supported_types.dbtype.Postgres:
				table_counts = self.count_postgres_tables(where)
			else: # for InnoDB tables these are MySQL's own estimates
				table_counts = self.db.query('SELECT table_schema, table_name, table_rows as counts FROM information_schema.tables' + where + ' ORDER BY table_schema, table_name')
		finally:
			if db is None:
				self.db.close()

		self.load(pcache_prefix,'schemas',schemaname,schema_counts)
		self.load(pcache_prefix,'table_counts',schemaname,table_counts)

	def count_postgres_tables(self,where):
		"""Return (schema, table, number of rows), leaving out any table this user can't read."""
		table_counts = []
		self.db.commit() # so that a table that can't be read only undoes its own query
		for schema_name, table_name in self.db.query('SELECT table_schema, table_name FROM information_schema.tables' + where + ' ORDER BY table_schema, table_name'):
			try:
				counts = self.db.queryone('SELECT count(*) FROM ' + quote_name(schema_name) + '.' + quote_name(table_name))
				table_counts.append((schema_name,table_name,counts))
			except Exception as e:
				self.db.dbconn.rollback()
				logging.warning('Could not count ' + schema_name + '.' + table_name + ': ' + str(e))
		return table_counts

	def load(self,cache_prefix,name,schemaname,rows):
		"""Replace the saved counts, for one schema or for all of them, and write them to a tsv file."""
		tablename = cache_table(self.sqlite,cache_prefix,name)
		if schemaname != '':
			self.sqlite.execute('DELETE FROM ' + tablename + ' WHERE upper(table_schema) = upper(?)',(schemaname,))
		else:
			self.sqlite.execute('DELETE FROM ' + tablename)

		for row in rows:
			values = [as_text(val) for val in row[:-1]] + [int(row[-1] or 0)]
			self.sqlite.execute('INSERT INTO ' + tablename + ' VALUES (' + ','.join('?' * len(values)) + ')',values)

		tsvfilename = clean_prefix(cache_prefix) + name + '.tsv'
		self.sqlite.export_query_to_csv('SELECT * FROM ' + tablename,tsvfilename,'\t')
		logging.info(tablename + ' has ' + str(self.sqlite.queryone('SELECT COUNT(*) FROM ' + tablename)) + ' rows, also saved to ' + tsvfilename)

def main():
	logging.basicConfig(level=logging.INFO)
	logging.info(' Starting Simple Analysis')
	runner(schemaname=sys.argv[1] if len(sys.argv) > 1 else '')

if __name__ == '__main__':
	main()
