import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as f
from pyspark.sql.functions import desc, col
from pyspark.sql.types import IntegerType
from pyspark.sql.window import Window
from pyspark.sql.functions import udf


spark = SparkSession.builder \
    .appName("Spark Program") \
    .getOrCreate()

path = "./sparkify_log_small.json"
file = spark.read.json(path)

# # Question 1
# 
# Which page did user id "" (empty string) NOT visit?

# TODO: write your code to answer question 1

#file.select("page").filter(file.userId == "").show()


# # Question 3
# 
# How many female users do we have in the data set?


# TODO: write your code to answer question 3

#print(
#    file.filter(file.gender == "F").count()
#)

# # Question 4
# 
# How many songs were played from the most played artist?

# TODO: write your code to answer question 4

files = file.filter(file.page == "NextSong") \
    .groupBy(file.artist).count() \
        .orderBy(desc("count")).first()

print(
    files["count"]
)

# # Question 5 (challenge)
# 
# How many songs do users listen to on average between visiting our home page? Please round your answer to the closest integer.
# 
# 

# TODO: write your code to answer question 5

wi = Window.partitionBy(file.userId).orderBy(desc("ts"))

ishome = udf(lambda ishome :int(ishome == "Home"), IntegerType())

filed = file.filter((file.page =="NextSong") | (file.page == "Home")) \
    .select("userId","page","ts") \
    .withColumn('homevisit', ishome(col('page'))) \
    .withColumn('period', f.sum('homevisit').over(wi))

filed.filter(filed.page=="NextSong") \
.groupBy('userId','period') \
.agg({'period':'count'}) \
.agg({'count(period)':'avg'}) \
    .show()