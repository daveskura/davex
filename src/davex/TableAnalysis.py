"""
  Dave Skura

  Analyze one table without the menu.
"""
import logging
import sys

from davex import supported_types
from davex.MySQLTableAnalysis import runner as MySQL_runner
from davex.PostgresTableAnalysis import runner as Postgres_runner

def main():
	logging.basicConfig(level=logging.INFO)
	databasetype = supported_types.ask_for_dbtype()
	cache_prefix = input('Name of this database in the cache (Demo): ') or 'Demo'
	schema_name = input('Schema: ')
	table_name = input('Table: ')
	if schema_name == '' or table_name == '':
		print('A schema and a table are needed')
		sys.exit(1)

	if databasetype == supported_types.dbtype.Postgres:
		Postgres_runner(cache_prefix,schema_name,table_name)
	else:
		MySQL_runner(cache_prefix,schema_name,table_name)

if __name__ == '__main__':
	main()
