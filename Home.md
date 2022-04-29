
* ww2572 Wei Wang
  * wrote the General Tutorial

* hs3239 Hanfu Shi
  * wrote the Problem and Solution part and gave a project example

# Spark SQL

## The Problem and Solution

* SQL is the lingua franca for doing analytics. However, it's pain in the neck to connect big data processing pipelines like Spark or Hadoop on an SQL database. Also, traditional Hadoop Hive queries run slowly so a new query engine is needed.

* Spark SQL is built as an Apache Spark module for working with structured data. Its main roles include seamlessly mixing SQL queries with Spark programs, connecting to all data sources in the same way, and Running SQL or HiveQL queries on existing warehouses.  It enables unmodified queries to run 100x faster than the traditional way

* Hive on spark is an alternative to Spark SQL. In fact, the two modules have the same contents. However, the spark industry focuses more on Spark SQL these years so it become more and more popular. Typically, hive on spark is slow and lacks thread security compared to Spark SQL

* In 4111, we learned SQL, query execution, and optimization. Query speed and big data analysis is a crucial topic for modern data scientists and data engineers. Therefore, we think giving a tutorial for Spark SQL is helpful for those who want to dive deep into query execution and big data analysis and develop a career based on that.  In the other words, our guide provides a different perspective to optimize query execution.

## General Tutorial
### Use Spark SQL in Python
#### 1. Download Spark SQL and Install it. 
* Use the [link](https://spark.apache.org/downloads.html) to download the latest version of Spark.  
* Install it using PyPi
```
!pip install pyspark
```
* Import Spark modules

Spark Session is the entry point of Spark, so we initialize SparkSession to use Spark.
```
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
```

#### 2. Create a DataFrame

There are multiple ways to create the same Dataframe.  
* Use a list of rows
```
from pyspark.sql import Row

df = spark.createDataFrame([
    Row(id=1, name='Wei', age=24, sex='Female', classes='Intro to databases'),
    Row(id=2, name='Hanfu', age=25, sex='Male', classes='Intro to databases'),
    Row(id=3, name='Xin', age=24, sex='Female', classes='Intro to databases')
])
```
* Use explicit schema
```
df = spark.createDataFrame([
    (1, 'Wei', 24, 'Female', 'Intro to databases'),
    (2, 'Hanfu', 25, 'Male', 'Intro to databases'),
    (3, 'Xin', 24, 'Female', 'Intro to databases')
], schema='id long, name string, age long, sex string, classes string')
```
* Use Pandas DataFrame
```
import pandas as pd
pandas_df=pd.DataFrame(
{
    'id': [1, 2, 3],
    'name': ['Wei', 'Hanfu', 'Xin'],
    'age': [24, 25, 24],
    'sex': ['Female', 'Male', 'Female'],
    'classes': ['Intro to databases', 'Intro to databases', 'Intro to databases']
})
df=spark.createDataFrame(pandas_df)
```
In addition, Spark DataFrame can also be converted to Pandas DataFrame. 
```
df.toPandas()
```
**All methods above create the same DataFrame**

#### 3. View the Data Frame
**To show the data frame and schema from above**
```
df.show()
df.printSchema()
```
<img width="359" alt="image" src="https://user-images.githubusercontent.com/93847013/165970741-b9ce5016-2612-431a-9111-f089c23d6e0d.png">

* Show top rows
```
df.show(2)
# only show the first two rows of the data frame.  
```
<img width="363" alt="Screen Shot 2022-04-29 at 11 10 48 AM" src="https://user-images.githubusercontent.com/93847013/165972852-0364ab41-263f-45a4-8664-6edac6d7ff6f.png">

* Show rows vertically 
```
df.show(2, vertical=True)
# If the row is too long, then you can make it vertically.  
```
<img width="271" alt="image" src="https://user-images.githubusercontent.com/93847013/165972982-1599023a-f4e3-4b8c-85ff-21d90c4a08d1.png">

* Show column names
```
df.columns
```
['id', 'name', 'age', 'sex', 'classes']

* Show schema
```
df.printSchema()
```
<img width="342" alt="image" src="https://user-images.githubusercontent.com/93847013/165973265-f55eda8c-7245-440d-b66d-e7325af53805.png">

* Show summary
```
df.describe().show()
```
<img width="547" alt="image" src="https://user-images.githubusercontent.com/93847013/165973345-4f9dc60d-b747-4f8c-9088-2df67c842143.png">

#### 4. Manipulate Data
* Select columns and return them as a new DataFrame
```
# Both is the same
df.select(df.name).show()
df.select('name').show()
```
* Select specified rows of the data
```
df.filter(df.id==1).show()
df.where(df.id==1).show()
# only select data where id equals to 1.
```
* Group data and get statistics
```
df.groupby('sex').count().show()
```
<img width="145" alt="image" src="https://user-images.githubusercontent.com/93847013/165975552-f4d0dd3e-1d02-4be2-9b89-c9e582b0829d.png">

#### 5. Import Data
* Import csv file
```
spark.read.csv('file_name.csv', header=True)
```
* Import JSON data
```
spark.read.json('file_name.json')
```

#### 6. SQL Execution
* Use the data frame to create a SQL temporary view
```
df.createOrReplaceTempView("2022Spring")
```
* Execute SQL query
```
sqlDF = spark.sql("SELECT name,classes FROM 2022Spring")
sqlDF.show()
```
<img width="233" alt="image" src="https://user-images.githubusercontent.com/93847013/165980297-f7908751-a7ec-41da-83c1-37a8368f0a55.png">

```
sqlDF = spark.sql("SELECT name,classes FROM 2022Spring WHERE id=1")
sqlDF.show()
```
<img width="245" alt="image" src="https://user-images.githubusercontent.com/93847013/165980509-01bb6fdb-d4f7-45c2-ab2f-9437799ce70e.png">

## Project I Example

My project is a web application developed for communities of universities to sell something they do not need. It requires efficient queries and analysis with more and more people using this application. The following code gives a solution combining Collaboratory with Spark SQL


Suppose we have exported the user table into CSV file (1 million users in practice, 11 here). we want to query the table and analyze the data. 

1. Download spark,jdk and findspark
![image](https://user-images.githubusercontent.com/90460825/165799028-cac1ef6e-607c-4325-ad12-3339a436e78d.png)

2. Import os and set the environment
![image](https://user-images.githubusercontent.com/90460825/165799154-71d78c63-1ef6-4eb2-a1ec-9b3ab3aaa819.png)

3. import SparkSession
![image](https://user-images.githubusercontent.com/90460825/165799217-ef151d86-5eed-497d-a506-28df4ba5f6c2.png)

4. load our data to csv
![image](https://user-images.githubusercontent.com/90460825/165799282-243cb673-682f-44e4-9d5c-245d6d2e7a79.png)

5. check the schema

![image](https://user-images.githubusercontent.com/90460825/165799319-1a8a2d94-7fbb-4972-86b1-1dc3ea9c1f69.png)

#### Query
1. Check all users who are older than 25
![image](https://user-images.githubusercontent.com/90460825/165799371-f20358f7-6e43-46f6-a10e-a2d4432becd4.png)

2. Calculate the average age

![image](https://user-images.githubusercontent.com/90460825/165799394-4d357dd9-9c60-4e00-af32-1e4d570e7a20.png)

3. A more complex query 
![image](https://user-images.githubusercontent.com/90460825/165799421-654822c8-dac0-4cbc-8c78-5819a5edf166.png)