"""
  Dave Skura, 2023
"""
from davex.csvtools import import_csv, run_command, yes_or_no

USAGE = """py -m davex.postgres_import [csv_filename] [tablename] [WithTruncate]

	WithTruncate = True to replace the rows in the table, or False to add to them (the default)"""

class dbimport():
	def __init__(self,csv_filename,tablename='',WithTruncate=False):
		self.tablename = import_csv('postgres',csv_filename,tablename,WithTruncate)

def from_command_line(csv_filename,tablename='',WithTruncate='False'):
	dbimport(csv_filename,tablename,yes_or_no(WithTruncate))

def main():
	run_command(USAGE,from_command_line,3)

if __name__ == '__main__':
	main()
