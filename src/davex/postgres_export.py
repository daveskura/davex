"""
  Dave Skura, 2023
"""
from postgresdave_package.postgresdave import postgres_db
from davex.csvtools import read_delimiter, run_command

USAGE = """py -m davex.postgres_export [tablename] [csvfilename] [delimiter]

	csvfilename = tablename.tsv unless you give one
	delimiter = tab unless you give one"""

class dbexport():
	def __init__(self,tablename='',csv_filename='',delimiter='\t'):
		csv_filename = csv_filename or tablename + '.tsv'
		self.mydb = postgres_db()
		try:
			self.mydb.export_table_to_csv(csv_filename,tablename,read_delimiter(delimiter))
		finally:
			self.mydb.close()

		print(tablename + ' exported to ' + csv_filename)

def main():
	run_command(USAGE,dbexport,3)

if __name__ == '__main__':
	main()
