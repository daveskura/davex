"""
  Dave Skura, 2023

  Shared by the import, export and extract programs for each database.
"""
import os
import sys

from schemawizard_package.schemawizard import schemawiz

def yes_or_no(text):
	"""Read the WithTruncate parameter.  Anything unclear is an error, because True deletes the table's rows."""
	answer = text.strip().lower()
	if answer in ('true','yes','y','1'):
		return True
	if answer in ('false','no','n','0',''):
		return False
	raise ValueError('WithTruncate must be True or False, not ' + text)

def read_delimiter(text):
	return '\t' if text in ('\\t','tab') else text

def ddl_filename(csv_filename,tablename):
	"""Return the name of the file to save the table design in, beside the csv file."""
	name = tablename or os.path.splitext(os.path.basename(csv_filename))[0]
	return os.path.join(os.path.dirname(csv_filename),'z.' + name + '.ddl')

def import_csv(dbname,csv_filename,tablename='',WithTruncate=False):
	"""Load a csv file into a table, creating the table if it isn't there.  Returns the table name."""
	wizard = schemawiz()
	db = getattr(wizard.dbthings,dbname + '_db')
	try:
		if tablename != '' and db.does_table_exist(tablename):
			loaded = getattr(wizard,'justload_' + dbname + '_from_csv')(csv_filename,tablename,WithTruncate)
		else:
			loaded = getattr(wizard,'createload_' + dbname + '_from_csv')(csv_filename,tablename,ddl_filename(csv_filename,tablename))
	finally:
		db.close()

	if not loaded:
		raise Exception(csv_filename + ' was not imported.  To add to a table that exists, give its name.')
	print(csv_filename + ' imported to ' + loaded)
	return loaded

def run_command(usage,action,most):
	"""Call action with the command line parameters, or show how to use the program."""
	parameters = sys.argv[1:]
	if len(parameters) == 0:
		print('usage: ')
		print(usage)
		return
	if len(parameters) > most:
		print('Error: Incorrect number of parameters.')
		print('')
		print('usage: ')
		print(usage)
		sys.exit(1)

	try:
		action(*parameters)
	except Exception as e:
		print(str(e))
		sys.exit(1)
