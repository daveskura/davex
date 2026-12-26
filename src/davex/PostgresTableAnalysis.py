"""
  Dave Skura

	Connect to Postgres
	Connect to local sqlite_db
	read table details
	calc metrics
	load metrics to table in sqlite cache tables
"""
import logging

from davex import supported_types
from davex.cache import as_text, clean_prefix, open_cache, open_database, quote_name, quote_text, save_profile

DBTYPE = supported_types.dbtype.Postgres

# types that Postgres can't compare, so they are compared as text
TYPES_AS_TEXT = ('json','xml','point','line','lseg','box','path','polygon','circle')

class runner():

	def __init__(self,cache_prefix='',selected_schema='',selected_table='',db=None,sqlite=None):
		"""Analyze one table.  Pass db to use a connection that is already open."""
		self.sqlite = sqlite or open_cache()
		self.db = db or open_database(DBTYPE,clean_prefix(cache_prefix)[:-1])
		try:
			row_counts = self.db.queryone('SELECT count(*) FROM ' + self.full_name(selected_schema,selected_table))
			table_comment = self.table_comment(selected_schema,selected_table)
			fields = []
			for col_name, data_type, col_comment in self.columns(selected_schema,selected_table):
				logging.info('Analyzing ' + col_name)
				sample_data, distinct_values = self.column_values(selected_schema,selected_table,col_name,data_type)
				indexes = '; '.join(self.indexes(selected_schema,selected_table,col_name))
				fields.append((col_name,sample_data,distinct_values,indexes,col_comment))

			save_profile(self.sqlite,cache_prefix,selected_schema,selected_table,row_counts,table_comment,fields)
		finally:
			if db is None:
				self.db.close()

		print('Analysis completed. ' + clean_prefix(cache_prefix) + 'table_metrics updated with stats from ' + selected_schema + '.' + selected_table)

	def full_name(self,schema_name,table_name):
		return quote_name(schema_name,DBTYPE) + '.' + quote_name(table_name,DBTYPE)

	def column_values(self,schema_name,table_name,col_name,data_type):
		"""Return (the first three values as [ a ][ b ][ c ], the number of different values)."""
		column = self.countable(quote_name(col_name,DBTYPE),data_type)
		tablename = self.full_name(schema_name,table_name)
		distinct_values = self.db.queryone('SELECT count(DISTINCT ' + column + ') FROM ' + tablename)
		samples = self.db.query('SELECT DISTINCT ' + column + ' FROM ' + tablename + ' WHERE ' + quote_name(col_name,DBTYPE) + ' IS NOT NULL ORDER BY 1 LIMIT 3')
		return ''.join(['[ ' + as_text(row[0]) + ' ]' for row in samples]), distinct_values

	def countable(self,column,data_type):
		return column + '::text' if data_type.lower() in TYPES_AS_TEXT else column

	def regclass(self,schema_name,table_name):
		return quote_text(self.full_name(schema_name,table_name)) + '::regclass'

	def table_comment(self,schema_name,table_name):
		return as_text(self.db.queryone('SELECT obj_description(' + self.regclass(schema_name,table_name) + ",'pg_class')"))

	def columns(self,schema_name,table_name):
		"""Return (name, type, comment) for each column."""
		data = self.db.query("""
			SELECT column_name, data_type, col_description(""" + self.regclass(schema_name,table_name) + """, ordinal_position::int)
			FROM information_schema.columns
			WHERE table_schema = """ + quote_text(schema_name) + ' and table_name = ' + quote_text(table_name) + """
			ORDER BY ordinal_position
		""")
		return [tuple(as_text(val) for val in row) for row in data]

	def indexes(self,schema_name,table_name,col_name):
		"""Return the definitions of the indexes that use a column."""
		data = self.db.query("""
			SELECT pg_get_indexdef(i.indexrelid)
			FROM pg_index i
				INNER JOIN pg_attribute a ON (a.attrelid = i.indrelid and a.attnum = ANY(i.indkey))
			WHERE i.indrelid = """ + self.regclass(schema_name,table_name) + ' and a.attname = ' + quote_text(col_name) + """
			ORDER BY 1
		""")
		return [as_text(row[0]) for row in data]
