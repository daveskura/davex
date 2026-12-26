"""
  Dave Skura

  Bar charts of a table that has been analyzed.
"""
import logging

from davex.cache import cache_table, clean_prefix, open_cache

def show_chart(cache_db,cache_prefix,selected_schema,selected_table,ylabel,measure):
	metrics_table = cache_table(cache_db,cache_prefix,'table_metrics')
	comments_table = cache_table(cache_db,cache_prefix,'table_comments')
	where = " WHERE schema_name = '" + selected_schema.replace("'","''") + "' and table_name = '" + selected_table.replace("'","''") + "'"

	if cache_db.queryone('SELECT COUNT(*) FROM ' + metrics_table + where) == 0:
		print('Show the table details first, so there is something to graph')
		return

	from querychart_package.querychart import charter # slow to load, so only when it is needed
	chart = charter()
	chart.schwiz.dbthings.sqlite_db = cache_db # draw from the same cache
	title = selected_schema + '.' + selected_table + ' (' + clean_prefix(cache_prefix)[:-1] + ')'
	sql = 'SELECT field_name as field, ' + measure + ' FROM ' + metrics_table + ' INNER JOIN ' + comments_table + ' USING (schema_name,table_name)' + where
	chart.csv_querybarchart(sql,'',title,'',ylabel,8)

def chart_counts(cache_db,cache_prefix,selected_schema,selected_table):
	show_chart(cache_db,cache_prefix,selected_schema,selected_table,'Distinct Values','distinct_values as counts')

def chart_percent(cache_db,cache_prefix,selected_schema,selected_table):
	show_chart(cache_db,cache_prefix,selected_schema,selected_table,'Diversity Percent (%)',
		'coalesce(round(distinct_values * 100.0 / nullif(row_counts,0),2),0) as diversity_pct')

def main(cache_prefix='',selected_schema='',selected_table=''):
	chart_counts(open_cache(),cache_prefix,selected_schema,selected_table)

if __name__ == '__main__':
	logging.basicConfig(level=logging.INFO)
	main(input('Name of the database in the cache (Demo): ') or 'Demo',input('Schema: '),input('Table: '))
