# Lab 2 - Big Data Programming

## Team - 5
* Charan Tej Thota - 26
* Prudhvi Reddy Malkapuram - 18
* Sai Bhavani Nikitha - 21

## Installations
* PyCharm &  Intellij IDE would be required and need to be installed from Intellij Community
* Pyspark installation would be required.
* Twitter developer access to be requested and API to be created.
* Scala spark shell is required.
* Graphx Dependencies with right version should be installed. (sbt files could be referred for the versions used).
* Spark SQL package is to be required for creating dataframe and apply filter conditions on the same. 
* Spark streaming package is required for streaming the near-real time data from twitter. 


## Topics of interest
### Spark streaming
Spark streaming is an extensible version of the spark core to analyse data in real time  streams. This can be realised in addition with high level functions like map, filter, reduce. This real time streams can also be fed to machine level algorithms to provide a sense of analytics in real time. However, spark streaming is not really a real time stream, it is provided a batch but very micro in nature which mimics it be a live stream.
### Graphx 
Graph is a defined structure of how data is stored. The most complex real life scenarios are represented in Graph for the ability to traverse through it and bring in a meaningful information. This capabilities of graph is extended into spark echo system with the help of Graphx API. This API is used to analyse real time or static data stream to understand several parameters like page rank, number of closed cycles. 
### Spark sql  
SQL means a structured query language, but hadoop being a file system in nature, there is a definite need to transition the age old users of relational database towards the big data. This is simply enabled by adding sql type language to query data with serious volumes of hadoop storage data in a format of sql.
### Socket programming  
Its known scenario, how the data transfer flows between systems. Most of them are through socket. In this Lab purposes, we have used tweepy to stream the data through the twitter developer APIs. Then the streamed data is then written over a socket which would listened by a pyspark powered client. With usage of high functions of Map and reduce, we could deduce the word count.   


## Challenges
### Question1
**Problem Statement**  
Finding Mutual Friends from facebook. Below is the example of how the algorithm should actually work.
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question1/Screenshot%20from%202019-11-22%2000-03-03.png)  

**Algorithm**  

![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question1/Screenshot%20from%202019-11-22%2000-16-40.png)  

The algorithm looks at the input which is present in the format below.
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question1/Screenshot%20from%202019-11-22%2000-06-26.png)  
The algorithm goes through every line and splits spaces and groups by key to arrive at values as below:

A B C D E F  
B A C D  
C A B E  
D A E F  
F D  


Keys are grouped by values. Then the friends are grouped as below with keys being in the order. So eventually this combination will be further mapped as below.  
A B - B C D E F  
A C - B C D E F  
A D - B C D E F  
A E - B C D E F  
A F - B C D E F  

A B - A C D  
B C - A C D  
B D - A C D  
  
A C - A B E  
B C - A B E  
C E - A B E  

A D -  A E F  
D E -  A E F  
D F -  A E F  

F D -   
  
The values are now reduced by key, and the intersection of the values from the two keys are supposed to be mutual friends for the two profiles. 

![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question1/Screenshot%20from%202019-11-22%2000-06-42.png)
  

**Results**  
Sample Input :  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question1/Screenshot%20from%202019-11-22%2000-18-55.png)  
Sample Output:  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question1/Screenshot%20from%202019-11-22%2000-06-42.png)  
Real Data Input:  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question1/Screenshot%20from%202019-11-22%2000-20-01.png)  
Real Output:  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question1/Screenshot%20from%202019-11-22%2000-20-48.png)  

### Question2  
**Problem Statement**  
Create  a  Spark  DataFrame  using  one  of  datasets and try  to  use  all  different StructType.
Perform   10   intuitive   questions   in   Dataset   (e.g.:   pattern   recognition,   topic discussion, most important terms, etc.). Use your innovation to think out of box. 
Perform  any  5  queries  in  Spark  RDD’s  and  Spark  Data  Frames.  Compare  the results.(  for  e.g. Selecting  no  of  times  Brazil  won  the  World  Cup  ,  Selecting  the Argentina WorldCup statistics etc)
Algorithm  
 
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-13-33.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-13-42.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-13-52.png)  

**Results**  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-16-22.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-16-31.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-16-35.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-16-44.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-18-55.png)   
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-19-03.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-19-13.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-19-20.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-19-26.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-19-32.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-19-42.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-48-46.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-48-57.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-49-14.png)   
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-49-29.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-49-38.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-50-06.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-52-02.png)   
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-52-13.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-52-24.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-52-35.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question2/Screenshot%20from%202019-11-22%2001-52-44.png)  

### Question3  
**Problem Statement**   
Perform Word-Count on Twitter Streaming Data using Spark.  
**Algorithm**  
Step1: Establish a server module which can use tweepy and use the authentication token created by twitter Developer API. This streams the data from the twitter based on the filters provided. The filters provided in our case are ['ghost', 'demon', 'mystery']. .  The same data streamed from Twitter developer API writes it back to TCP socket. 
Step2: This socket is further heard from the client which stream it as RDD (resilient data set). Streaming in apache spark works as a micro batch, so after 10 seconds an RDD would be streamed. Such RDD would be used for processing word count using RDD data set.

![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question3/Screenshot%20from%202019-11-22%2002-02-54.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question3/Screenshot%20from%202019-11-22%2002-03-01.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question3/Screenshot%20from%202019-11-22%2002-03-11.png)  


**Results:**   
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question3/Screenshot%20from%202019-11-22%2002-03-37.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question3/Screenshot%20from%202019-11-22%2002-03-46.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question3/Screenshot%20from%202019-11-22%2002-03-53.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question3/Screenshot%20from%202019-11-22%2002-04-03.png)  
 
### Question4
**Problem Statement**  
Perform the following tasks
Perform Page Rank
State importance of using graphx on the chosen dataset

**Algorithm**  
Perform Page Rank
Considering NashVille Meetup dataset for applying.  
DataSet: meta-groups.csv - Provides the meta data of the edges, which means its provides information about the vertices connecting the edges. This dataset can be used as vertices.   
DataSet: group-edges.csv - Provides the group edges, where it provides information on the vertices connecting to different edges. It also means to provide the weights related to both edges.   
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question4/Screenshot%20from%202019-11-22%2002-13-53.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question4/Screenshot%20from%202019-11-22%2002-14-02.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question4/Screenshot%20from%202019-11-22%2002-14-10.png)  
 
**State importance of using graphx on the chosen dataset:**   
Graph is a way of structuring data, where every entity is considered as a VERTEX, and the connection between two nodes is represented as an EDGE. When bringing this analogy to real world scenario of the chosen data set, a meetup group can be considered as VERTEX and if two meetup groups are known to each other they can be represented as an EDGE. 

In practical sense, supposing a meetup group A (who is focussed on travelling) to meet B (who is focussed on buying/selling) to get some details of the events. We can represent this need by a shortest path algorithm which can be analyzed in three ways. 
Case1 : A is a direct connection to B, the shortest path would be going from to B.
Case 2: A is not direct connection to B, but a connection to a connection, this means as long as path exists, A can take a path via their connection and resultantly go to B vertex for dealing their requirements. 
Case 3: A is not a connection of B, it means, there is no way A can reach B, this can also be determined by using the shortest path algorithm.  

In another practical sense, A finds out that, there are a number of groups who are focussed on social events. So, A wants to find out who is the most active group which conducts social events meetup group, So, a page rank algorithm will help to rate the meetup group, which seemed to be the busiest. 

In another practical case, supposing A wants to find out mutual connections with B, so that a combined event could be held, it can be done by identifying the closed cycles between number of meetup groups which should be a good place to start a group combined events. If A wants to limit his to 2 other partners, then possibly we could also used triangles count algorithm to find out who could he really host events with.  

**Results**  
After run is commenced. The details of the data frame with respect to its schema is printed. But for graph to be created we need data frames of vertices to have unique identifier (id column) and edge should have src and destination as must. Hence, subsequent screenshot shows how the vertices are renamed before preparing graph.  

PageRank algorithm is used from the predefined methods. Pagerank algorithm also works for google searching. In a nutshell, page rank is algorithm which rank pages, so the best ranked pages would be available at the user’s hand on searching of the specific topic. Page rank internally works by identifying how much a page is referred in other site which makes it highly rated and algorithm believes it as best resource to be served to the user.  
 
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question4/Screenshot%20from%202019-11-22%2002-24-17.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question4/Screenshot%20from%202019-11-22%2002-24-27.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question4/Screenshot%20from%202019-11-22%2002-24-34.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question4/Screenshot%20from%202019-11-22%2002-24-47.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question4/Screenshot%20from%202019-11-22%2002-24-57.png)  
![](https://github.com/charantej224/Lab2_Big_Data_programming/blob/master/images/Question4/Screenshot%20from%202019-11-22%2002-25-03.png)  

## Limitations
* Python API for graph frames failed several times loading JVM and thus we need to resort to using scala over python for question4. 
* Mitigations attempted: Applied pyspark to load from spark with --packages names with graphframe dependencies.
* Streaming of Twitter is not real time and could be directly attempted with RDD, but rather the streamed data is pushed into socket and then streaming is applied on the top of sockets. 
* Scala has twitter utls API non functional, hence forcing us to resort to the python way of streaming the data. 
* Mitigation : from through search of stack overflow it has been identified the version of the API are not stable enough to proceed development with it, causing it to exhibit inconsistent behavior.
* Streaming of API is not really a real time operation, rather its a near real time scenario, where RDD are processed in batches after the data is streamed. 
* This echo system demands a fully capable computing system, where lack of resources has troubled us to run high end volumes of data in twittter. 
* Several versions of each system of the framework used in scala has resulted in not being stable. 



## Contributions


**Question 1**  
Design : Charan 60%, Prudhvi 20%,Nikitha 20%  
Build : Charan 60%, Prudhvi 20%,Nikitha 20%  
Documentation : Prudhvi 100%  
Github wiki - Nikitha - 100%    
**Question 2**  
Design : Nikitha 50%, Prudhvi 30%, Charan 20%  
Build : Nikitha 50%, Prudhvi 50%  
Documentation : Prudhvi 100%  
Github wiki - Nikitha 100%    
**Question 3**  
Design : Charan 40%, Prudhvi 20%, Nikitha 20%  
Build : Charan 100%  
Documentation : Prudhvi 30%, Charan - 20%, Nikitha 50%   
Github wiki - Prudhvi - 50%, Nikitha - 50%    
**Question 4**  
Design : Charan 50%, Prudhvi 30% Niktha - 50%  
Build : Charan 70% Prudhvi - 15% Nikitha 15%  
Documentation : Prudhvi 35%, NIkitha 35% Charan 30%  
Github wiki - Prudhvi - 50%, Nikitha - 50%  
Graph explanation - Prudhvi 40%, NIkitha 40% Charan 20%    


## References
* https://www.linkedin.com/pulse/apache-spark-streaming-twitter-python-laurent-weichberger/
* https://github.com/stefanobaghino/spark-twitter-stream-example
* https://spark.apache.org/graphx/
* https://towardsdatascience.com/graphs-and-paths-pagerank-54f180a1aa0a
* https://snap.stanford.edu/data/egonets-Facebook.html
* http://stevekrenzel.com/finding-friends-with-mapreduce
* https://spark.apache.org/docs/latest/sql-programming-guide.html
* https://spark.apache.org/sql/
* https://www.tutorialspoint.com/spark_sql/spark_sql_quick_guide.htm

