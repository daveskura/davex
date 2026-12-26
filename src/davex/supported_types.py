"""
  Dave Skura

"""
import sys
from enum import Enum

class dbtype(Enum):
	nodb = 0
	Postgres = 1
	MySQL = 2
	SQLite = 3 # only used for the cache

def ask_for_dbtype():
	print('What type of database do you want to analyze?')
	print('1. Postgres')
	print('2. MySQL')
	selectchar = input('select (1,2): ').strip()
	if selectchar == '1':
		return dbtype.Postgres
	elif selectchar == '2':
		return dbtype.MySQL
	sys.exit(0)
