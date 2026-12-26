"""
  Dave Skura

  Shared by the analysis programs: the local sqlite cache, and quoting for SQL.
"""
from sqlitedave_package.sqlitedave import sqlite_db
from postgresdave_package.postgresdave import postgres_db
from mysqldave_package.mysqldave import mysql_db

from davex import supported_types

CACHE_TABLES = {
	'schemas': 'table_schema text, counts integer',
	'table_counts': 'table_schema text, table_name text, counts integer',
	'table_comments': 'schema_name text, table_name text, row_counts int, table_comments text',
	'table_metrics': 'schema_name text, table_name text, field_name text, sample_data text, distinct_values int, indexes text, field_comments text'
}

def open_cache():
	"""Open the saved sqlite database, or local_sqlite_db in this folder."""
	cache_db = sqlite_db()
	if cache_db.db_conn_dets.DB_NAME == '':
		cache_db.db_conn_dets.DB_NAME = 'local_sqlite_db'
	cache_db.connect()
	return cache_db

def open_database(databasetype,name):
	"""Connect to a database by the name it was given.  The name's connection details are asked for if they aren't saved."""
	if databasetype == supported_types.dbtype.Postgres:
		db = postgres_db(name)
	elif databasetype == supported_types.dbtype.MySQL:
		db = mysql_db(name)
	else:
		raise ValueError('Only Postgres and MySQL can be analyzed')
	db.connect()
	return db

def clean_prefix(cache_prefix):
	"""Return a cache name ending in one underscore, such as demo_, or '' for no name."""
	name = cache_prefix.rstrip('_')
	return name + '_' if name != '' else ''

def quote_name(name,databasetype=supported_types.dbtype.SQLite):
	if databasetype == supported_types.dbtype.MySQL:
		return '`' + name.replace('`','``') + '`'
	return '"' + name.replace('"','""') + '"'

def quote_text(text,databasetype=supported_types.dbtype.Postgres):
	if databasetype == supported_types.dbtype.MySQL:
		text = text.replace('\\','\\\\')
	return "'" + text.replace("'","''") + "'"

def as_text(val):
	"""Return a database value as text.  Some MySQL versions return these as bytes."""
	if val is None:
		return ''
	if isinstance(val,(bytes,bytearray)):
		return val.decode('utf-8',errors='replace')
	return str(val)

def cache_table(cache_db,cache_prefix,name):
	"""Return the quoted name of a cache table, creating the table if it isn't there."""
	tablename = quote_name(clean_prefix(cache_prefix) + name)
	cache_db.execute('CREATE TABLE IF NOT EXISTS ' + tablename + ' (' + CACHE_TABLES[name] + ')')
	return tablename

def empty_cache(cache_db,cache_prefix):
	"""Remove what was saved about one database.  Other tables in the file are left alone."""
	for name in CACHE_TABLES:
		cache_db.execute('DROP TABLE IF EXISTS ' + quote_name(clean_prefix(cache_prefix) + name))

def save_profile(cache_db,cache_prefix,schema_name,table_name,row_counts,table_comments,fields):
	"""Replace the saved profile of a table.  fields holds (field_name, sample_data, distinct_values, indexes, comments)."""
	comments_table = cache_table(cache_db,cache_prefix,'table_comments')
	metrics_table = cache_table(cache_db,cache_prefix,'table_metrics')
	for tablename in (comments_table,metrics_table):
		cache_db.execute('DELETE FROM ' + tablename + ' WHERE schema_name = ? and table_name = ?',(schema_name,table_name))

	cache_db.execute('INSERT INTO ' + comments_table + ' (schema_name,table_name,row_counts,table_comments) VALUES (?,?,?,?)',
		(schema_name,table_name,row_counts,table_comments))
	for field in fields:
		cache_db.execute('INSERT INTO ' + metrics_table + ' (schema_name,table_name,field_name,sample_data,distinct_values,indexes,field_comments) VALUES (?,?,?,?,?,?,?)',
			(schema_name,table_name) + tuple(field))
