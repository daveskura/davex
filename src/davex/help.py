"""
  Dave Skura, Dec,2022

  Describes each davex program.
"""
import sys

IMPORT_HELP = """\t csv_filename <text> eg. 'anyfilename.csv'
\t tablename <text> eg. 'anytablename'
\t WithTruncate <bool> True replaces the rows in the table, False adds to them (the default)
"""
EXPORT_HELP = """\t tablename <text>  eg 'anytablename'
\t csvfilename <text>  eg 'anyfilename.csv' (tablename.tsv is default)
\t delimiter <char>  eg. '~' (tab is default)
"""

PROGRAMS = [
	('run','',' - a menu for exploring a database'),
	('SimpleAnalysis','[schema]',"""
Count the tables in each schema and the rows in each table of a Postgres or MySQL database.
\t saves them in the local cache tables <*_schemas> and <*_table_counts>
\t and in the files <*_schemas.tsv> and <*_table_counts.tsv>
For MySQL the row counts are the server's own estimates."""),
	('TableAnalysis','',' - analyze one table without the menu'),
	('sqliter','[-f sqlfilename] [SQL Statement]',"""
Run a query on the local cache.
py -m davex.sqliter -f sqlfilename
py -m davex.sqliter "SELECT * FROM Demo_table_counts ORDER BY counts DESC limit 10"
"""),
]
for dbname in ('sqlite','postgres','mysql'):
	PROGRAMS += [
		(dbname + '_export','[tablename] [csvfilename] [delimiter]',EXPORT_HELP),
		(dbname + '_import','[csv_filename] [tablename] [WithTruncate]',IMPORT_HELP),
		(dbname + '_extract','[query] [csvfilename] [delimiter]',''),
	]

def show(program):
	name, parameters, description = program
	print('Usage: py -m davex.' + name + ' ' + parameters)
	if description != '':
		print(description)

def main():
	if len(sys.argv) > 1:
		for program in PROGRAMS:
			if program[0].lower() == sys.argv[1].strip().lower():
				show(program)
				return
		print('There is no program named ' + sys.argv[1])
		sys.exit(1)

	print('')
	print('Modules: ')
	for nbr, program in enumerate(PROGRAMS,1):
		print(str(nbr) + '. py -m davex.' + program[0])
	print('')

	while True:
		answer = input('select (1 to ' + str(len(PROGRAMS)) + ', or enter to exit): ').strip()
		print('')
		if answer.isascii() and answer.isdigit() and 1 <= int(answer) <= len(PROGRAMS):
			show(PROGRAMS[int(answer)-1])
		else:
			return

if __name__ == '__main__':
	main()
