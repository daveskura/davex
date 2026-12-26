"""
  Dave Skura

	Connect to MySQL
	Connect to local sqlite_db
	read table details
	calc metrics
	load metrics to table in sqlite cache tables
"""
import logging

from davex import supported_types
from davex.cache import as_text, clean_prefix, open_cache, open_database, quote_name, quote_text, save_profile

DBTYPE = supported_types.dbtype.MySQL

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
		return column

	def where_table(self,schema_name,table_name):
		return ' WHERE table_schema = ' + quote_text(schema_name,DBTYPE) + ' and table_name = ' + quote_text(table_name,DBTYPE)

	def table_comment(self,schema_name,table_name):
		return as_text(self.db.queryone('SELECT table_comment FROM information_schema.tables' + self.where_table(schema_name,table_name)))

	def columns(self,schema_name,table_name):
		"""Return (name, type, comment) for each column."""
		data = self.db.query('SELECT column_name, data_type, column_comment FROM information_schema.columns' +
			self.where_table(schema_name,table_name) + ' ORDER BY ordinal_position')
		return [tuple(as_text(val) for val in row) for row in data]

	def indexes(self,schema_name,table_name,col_name):
		"""Return the names of the indexes that use a column."""
		data = self.db.query('SELECT DISTINCT index_name FROM information_schema.statistics' +
			self.where_table(schema_name,table_name) + ' and column_name = ' + quote_text(col_name,DBTYPE) + ' ORDER BY 1')
		return [as_text(row[0]) for row in data]
