# Homework Answer and Guidem

- Create a Flink job that sessionizes the input data by IP address and host
- Use a 5 minute gap
The 2 criteria above is outlined in session_job.py

- Answer these questions
  - Q1.sql -> What is the average number of web events of a session from a user on Tech Creator?
  - Q2.sql -> Compare results between different hosts (zachwilson.techcreator.io, zachwilson.tech, lulu.techcreator.io)

How to run the homework:
1. Run the docker container for flink and pgadmin.
2. If not yet created, create the session_job in the Makefile file.
3. Run the session_job job
4. In pgadmin, run the queries in q1 and q2.
