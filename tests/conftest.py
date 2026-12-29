import os
import time

os.environ['TZ'] = 'UTC'
time.tzset()

# No test run may report usage statistics, whatever flags its dbt project sets
os.environ['DO_NOT_TRACK'] = '1'


# Import the standard integration fixtures as a plugin
# Note: fixtures with session scope need to be local
pytest_plugins = ["dbt.tests.fixtures.project"]
