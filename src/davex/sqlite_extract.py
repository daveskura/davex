"""
  Dave Skura, 2023
"""
from sqlitedave_package.sqlitedave import sqlite_db
from davex.csvtools import read_delimiter, run_command

USAGE = """py -m davex.sqlite_extract [query] [csvfilename] [delimiter]

	csvfilename = query.tsv unless you give one
	delimiter = tab unless you give one"""

class dbexport():
	def __init__(self,query='',csv_filename='',delimiter='\t'):
		csv_filename = csv_filename or 'query.tsv'
		self.mydb = sqlite_db()
		try:
			self.mydb.export_query_to_csv(query,csv_filename,read_delimiter(delimiter))
		finally:
			self.mydb.close()

		print('query exported to ' + csv_filename)

def main():
	run_command(USAGE,dbexport,3)

if __name__ == '__main__':
	main()
