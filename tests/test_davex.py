"""
Run with: py -m pytest tests

Everything runs in temporary folders.  The Postgres tests are skipped unless DAVEX_TEST_PGPORT
is the port of a throwaway Postgres server on this computer that accepts the user postgres.
"""
import os
import subprocess
import sys

import pytest

from davex import SimpleAnalysis, cache, cache_chart_counts, run, supported_types
from davex.MySQLTableAnalysis import runner as MySQL_runner
from davex.PostgresTableAnalysis import runner as Postgres_runner

SRC = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),'src')
PGPORT = os.environ.get('DAVEX_TEST_PGPORT')
MySQL = supported_types.dbtype.MySQL
Postgres = supported_types.dbtype.Postgres

@pytest.fixture
def folder(tmp_path,monkeypatch):
	monkeypatch.chdir(tmp_path)
	return tmp_path

def command(folder,*args,**kwargs):
	env = dict(os.environ,PYTHONPATH=SRC,MPLBACKEND='Agg')
	return subprocess.run([sys.executable,'-m'] + list(args),cwd=folder,env=env,capture_output=True,text=True,timeout=60,input=kwargs.get('input',''))

def answer(monkeypatch,keys='',lines=()):
	keys, lines = iter(keys), iter(lines)
	monkeypatch.setattr(run.readchar,'readchar',lambda: next(keys))
	monkeypatch.setattr('builtins.input',lambda prompt='': next(lines))

class StandInMySQL:
	"""Answers the queries for one table named city's, with bytes as some MySQL versions send."""
	def __init__(self):
		self.queries = []
		self.dbconn = None
	def queryone(self,sql):
		self.queries.append(sql)
		if 'table_comment' in sql: return b"it's a table"
		if 'DISTINCT' in sql: return 2
		if 'VERSION' in sql: return '5.7.1'
		return 4
	def query(self,sql):
		self.queries.append(sql)
		if 'column_name, data_type' in sql: return [(b'group',b'int',b"o'clock"),('name','varchar','')]
		if 'index_name' in sql: return [('PRIMARY',),('second',)] if "'group'" in sql else []
		if 'count(*)' in sql: return [('world',2)]
		if 'table_rows' in sql: return [('world','city',4),('world','empty',None)]
		if 'DISTINCT table_schema' in sql: return [('world',),('x',)]
		if 'information_schema.tables' in sql: return [('world','city'),('world','empty')]
		return [(1,),(2,)]
	def close(self): pass

def metrics(db,prefix='Demo_'):
	return list(db.query('SELECT field_name,sample_data,distinct_values,indexes,field_comments FROM ' + prefix + 'table_metrics ORDER BY rowid'))

def test_mysql_profile(folder):
	cache_db = cache.open_cache()
	db = StandInMySQL()
	for _ in range(2): # a second run replaces the first
		MySQL_runner('Demo','world',"city's",db,cache_db)
	assert metrics(cache_db) == [('group','[ 1 ][ 2 ]',2,'PRIMARY; second',"o'clock"),('name','[ 1 ][ 2 ]',2,'','')]
	assert list(cache_db.query('SELECT * FROM Demo_table_comments')) == [('world',"city's",4,"it's a table")]
	assert "SELECT count(DISTINCT `group`) FROM `world`.`city's`" in db.queries

def test_counts_for_one_schema_leave_the_others(folder):
	cache_db = cache.open_cache()
	db = StandInMySQL()
	SimpleAnalysis.runner(MySQL,'Demo_','',db,cache_db)
	cache_db.execute("INSERT INTO Demo_schemas VALUES ('other',9)")
	cache_db.execute("INSERT INTO Demo_table_counts VALUES ('other','t',9)")
	SimpleAnalysis.runner(MySQL,'Demo_','world',db,cache_db)
	assert sorted(cache_db.query('SELECT * FROM Demo_schemas')) == [('other',9),('world',2)]
	assert sorted(cache_db.query('SELECT * FROM Demo_table_counts')) == [('other','t',9),('world','city',4),('world','empty',0)]
	assert (folder / 'Demo_schemas.tsv').read_text().splitlines()[0] == 'table_schema\tcounts'

def test_empty_cache_leaves_other_tables(folder):
	cache_db = cache.open_cache()
	for prefix in ('Demo','Other'):
		cache.save_profile(cache_db,prefix,'s','t',1,'',[])
	cache_db.execute('CREATE TABLE z_log (id int)')
	cache.empty_cache(cache_db,'Demo_')
	names = [row[0] for row in cache_db.query('SELECT name FROM sqlite_master ORDER BY name')]
	assert names == ['Other_table_comments','Other_table_metrics','z_log']

def test_menu(folder,monkeypatch,capsys):
	charts = []
	monkeypatch.setattr(run,'open_database',lambda dbtype,name: StandInMySQL())
	monkeypatch.setattr(run,'chart_counts',lambda *a: charts.append(a[2:]))
	monkeypatch.setattr(run,'chart_percent',lambda *a: charts.append(a[2:]))
	# 6 with no table, pick schema 1, table 1, details, both charts, count, saved tables, cache, empty, exit
	answer(monkeypatch,'6' + '11' + '31' + '6' + '78' + '5' + '42' + '01' + '1' + 'x' + 'q',['','2'])
	run.main()
	out = capsys.readouterr().out
	assert 'Select a table first' in out and 'field name:  group' in out
	assert charts == [('world','city')] * 2
	assert 'world.city selected.' in out and 'Emptied the cache' in out

	answer(monkeypatch,'2' + 'q') # the database is remembered by name
	run.main()
	assert 'MySQL:5.7.1' in capsys.readouterr().out

def test_failed_connection_is_not_remembered(folder,monkeypatch):
	def fail(dbtype,name): raise RuntimeError('no server')
	monkeypatch.setattr(run,'open_database',fail)
	answer(monkeypatch,'',['Demo','1'])
	cache_db = cache.open_cache()
	with pytest.raises(RuntimeError):
		run.cacheinstancemgr(cache_db).ask_for_instance()
	assert cache_db.queryone('SELECT count(*) FROM cache_instances') == 0

def test_charts(folder,monkeypatch,capsys):
	monkeypatch.setenv('MPLBACKEND','Agg')
	from querychart_package import querychart
	drawn = []
	real_bar = querychart.plt.bar
	monkeypatch.setattr(querychart.plt,'bar',lambda x,y,**k: (drawn.append((list(x),list(y))),real_bar(x,y,**k)))
	cache_db = cache.open_cache()
	cache_chart_counts.chart_counts(cache_db,'Demo','s',"t's")
	assert 'first' in capsys.readouterr().out
	cache.save_profile(cache_db,'Demo','s',"t's",4,'',[('a','',1,'',''),('b','',3,'','')])
	cache_chart_counts.chart_counts(cache_db,'Demo','s',"t's")
	cache_chart_counts.chart_percent(cache_db,'Demo','s',"t's")
	cache.save_profile(cache_db,'Demo','s','empty',0,'',[('a','',0,'','')])
	cache_chart_counts.chart_percent(cache_db,'Demo','s','empty')
	assert drawn == [(['a','b'],[1,3]),(['a','b'],[25.0,75.0]),(['a'],[0])]

def test_programs(folder):
	result = command(folder,'davex.help','simpleanalysis')
	assert result.returncode == 0 and 'davex.SimpleAnalysis' in result.stdout and 'dbx' not in result.stdout
	assert command(folder,'davex.help','nope').returncode == 1
	assert command(folder,'davex.help',input='1\n\n').returncode == 0
	result = command(folder,'davex.sqliter','SELECT 6*7 as n')
	assert result.returncode == 0 and '42' in result.stdout
	assert command(folder,'davex.sqliter','SELECT * FROM missing').returncode == 1
	assert command(folder,'davex.sqliter').returncode == 0
	(folder / 'q.sql').write_text('SELECT 43 as n')
	assert '43' in command(folder,'davex.sqliter','-f','q.sql').stdout

def test_import_adds_or_replaces(folder):
	from sqlitedave_package.sqlitedave import sqlite_db
	db = sqlite_db('mine.db')
	db.saveConnectionDefaults('mine.db')
	(folder / 'a.csv').write_text('id,name\n1,dave\n')
	counts = []
	for extra in ((),('False',),('True',)):
		assert command(folder,'davex.sqlite_import','a.csv','people',*extra).returncode == 0
		counts.append(db.queryone('SELECT count(*) FROM people'))
	assert counts == [1,2,1]

@pytest.mark.parametrize('program',[db + '_' + action for db in ('sqlite','postgres','mysql') for action in ('import','export','extract')])
def test_usage(folder,program):
	result = command(folder,'davex.' + program)
	assert result.returncode == 0 and 'davex.' + program in result.stdout

@pytest.mark.skipif(not PGPORT,reason='needs a throwaway Postgres server')
def test_real_postgres(folder,monkeypatch,capsys):
	from postgresdave_package.postgresdave import postgres_db
	monkeypatch.setenv('PGPORT',PGPORT)
	db = postgres_db('Demo')
	db.useConnectionDetails('postgres','x','127.0.0.1',PGPORT,'postgres','public')
	for sql in ('DROP SCHEMA IF EXISTS "My city" CASCADE','CREATE SCHEMA "My city"',
		'CREATE TABLE "My city"."city public" (id int PRIMARY KEY, "Order" text, customer_id int, j json, tags int[])',
		'CREATE INDEX byorder ON "My city"."city public" ("Order")',
		'COMMENT ON TABLE "My city"."city public" IS \'it\'\'s mine\'','COMMENT ON COLUMN "My city"."city public"."Order" IS \'o\'\'clock\'',
		"INSERT INTO \"My city\".\"city public\" VALUES (1,'a',5,'{}',NULL),(2,'b',5,'[1]','{1,2}'),(3,NULL,5,'{}',NULL)",
		'CREATE TABLE "My city".empty (n int)','CREATE VIEW "My city".broken AS SELECT 1 as n FROM "My city"."city public" WHERE 1/(id-1) > 0'):
		db.execute(sql)
	db.commit()

	cache_db = cache.open_cache()
	Postgres_runner('Demo','My city','city public',db,cache_db)
	rows = metrics(cache_db)
	assert [row[:3] for row in rows] == [('id','[ 1 ][ 2 ][ 3 ]',3),('Order','[ a ][ b ]',2),('customer_id','[ 5 ]',1),('j','[ [1] ][ {} ]',2),('tags','[ [1, 2] ]',1)]
	assert 'PRIMARY' not in rows[2][3] and rows[2][3] == '' and 'byorder' in rows[1][3] and 'pkey' in rows[0][3]
	assert rows[1][4] == "o'clock"
	assert list(cache_db.query('SELECT row_counts,table_comments FROM Demo_table_comments')) == [(3,"it's mine")]

	Postgres_runner('Demo','My city','empty',db,cache_db)
	SimpleAnalysis.runner(Postgres,'Demo_','My city',db,cache_db)
	assert sorted(cache_db.query('SELECT * FROM Demo_table_counts')) == [('My city','city public',3),('My city','empty',0)]
	SimpleAnalysis.runner(Postgres,'Demo_','',db,cache_db)

	monkeypatch.setattr(run,'open_database',lambda dbtype,name: db)
	answer(monkeypatch,'32' + '6' + 'q',['Demo','1'])
	run.main()
	assert 'field name:' in capsys.readouterr().out
