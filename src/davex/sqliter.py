"""
  Dave Skura

  Runs a query on the local cache.
"""
import sys

from davex.cache import open_cache

def main():
	parameters = sys.argv[1:]
	if len(parameters) == 0:
		print('usage: \n')
		print('py -m davex.sqliter -f sqlfilename ')
		print('py -m davex.sqliter "SELECT SQL Statement"')
		print('py -m davex.sqliter "SELECT * FROM Demo_table_counts ORDER BY counts DESC limit 10"')
		print('\nTables:\n')
		sql = "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name"
	elif parameters[0].lower() == '-f':
		if len(parameters) != 2:
			print('-f needs the name of a file')
			sys.exit(1)
		with open(parameters[1],'r',encoding='utf-8-sig') as f:
			sql = f.read()
	else:
		sql = parameters[0]

	sqlite = open_cache()
	try:
		print(sqlite.export_query_to_str(sql,'\t'))
	except Exception as e:
		print(str(e))
		sys.exit(1)
	finally:
		sqlite.close()

if __name__ == '__main__':
	main()
