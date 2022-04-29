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

#### 5. Import or Export Data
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

