-- Safe to run again: does not drop or change an existing table.
CREATE DATABASE IF NOT EXISTS student_db;
USE student_db;
CREATE TABLE IF NOT EXISTS students (
  student_id INT PRIMARY KEY, name VARCHAR(100) NOT NULL, age INT, email VARCHAR(150),
  course VARCHAR(100), marks INT, loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP);
