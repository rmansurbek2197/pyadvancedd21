import pandas as pd
from datetime import datetime, timedelta

class Extract:
    def __init__(self, data_source):
        self.data_source = data_source

    def extract_data(self):
        data = pd.read_csv(self.data_source)
        return data

class Transform:
    def __init__(self, data):
        self.data = data

    def transform_data(self):
        self.data['date'] = pd.to_datetime(self.data['date'])
        self.data['date'] = self.data['date'].apply(lambda x: x + timedelta(days=1))
        return self.data

class Load:
    def __init__(self, data, target):
        self.data = data
        self.target = target

    def load_data(self):
        self.data.to_csv(self.target, index=False)

class ETL:
    def __init__(self, data_source, target):
        self.data_source = data_source
        self.target = target

    def run_etl(self):
        extract = Extract(self.data_source)
        data = extract.extract_data()
        transform = Transform(data)
        data = transform.transform_data()
        load = Load(data, self.target)
        load.load_data()

class IncrementalETL(ETL):
    def __init__(self, data_source, target, last_run_date):
        super().__init__(data_source, target)
        self.last_run_date = last_run_date

    def run_etl(self):
        extract = Extract(self.data_source)
        data = extract.extract_data()
        data = data[data['date'] > self.last_run_date]
        transform = Transform(data)
        data = transform.transform_data()
        load = Load(data, self.target)
        load.load_data()

data_source = 'data.csv'
target = 'output.csv'
last_run_date = datetime.now() - timedelta(days=1)

etl = IncrementalETL(data_source, target, last_run_date)
etl.run_etl()

def get_last_run_date(file_path):
    data = pd.read_csv(file_path)
    if data.empty:
        return datetime.min
    else:
        return data['date'].max()

def run_incremental_etl(data_source, target, last_run_date):
    etl = IncrementalETL(data_source, target, last_run_date)
    etl.run_etl()
    return get_last_run_date(target)

data_source = 'data.csv'
target = 'output.csv'

last_run_date = get_last_run_date(target)
run_incremental_etl(data_source, target, last_run_date)

while True:
    last_run_date = get_last_run_date(target)
    run_incremental_etl(data_source, target, last_run_date)