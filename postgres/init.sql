-- This runs as the postgres superuser on startup
CREATE DATABASE creditdb;
CREATE DATABASE airflow;

-- Build credit scoring schema in creditdb
\c creditdb;

CREATE TABLE customers (
    customer_id  VARCHAR(50) PRIMARY KEY,
    name         VARCHAR(100),
    age          INT,
    email        VARCHAR(100),
    created_at   TIMESTAMP DEFAULT NOW()
);

CREATE TABLE credit_scores (
    id           SERIAL PRIMARY KEY,
    customer_id  VARCHAR(50) REFERENCES customers(customer_id),
    score        FLOAT,
    risk_tier    VARCHAR(20),
    scored_at    TIMESTAMP DEFAULT NOW()
);

CREATE TABLE transactions (
    id           SERIAL PRIMARY KEY,
    customer_id  VARCHAR(50),
    amount       FLOAT,
    category     VARCHAR(50),
    status       VARCHAR(20),
    event_time   TIMESTAMP
);

CREATE TABLE risk_flags (
    id           SERIAL PRIMARY KEY,
    customer_id  VARCHAR(50),
    flag_type    VARCHAR(50),
    flagged_at   TIMESTAMP DEFAULT NOW()
);

INSERT INTO customers (customer_id, name, age, email) VALUES
('C001', 'Ravi Sharma',      34, 'ravi@example.com'),
('C002', 'Priya Mehta',      28, 'priya@example.com'),
('C003', 'Arjun Das',        45, 'arjun@example.com'),
('C004', 'Sneha Patel',      31, 'sneha@example.com'),
('C005', 'Vikram Nair',      52, 'vikram@example.com'),
('C006', 'Ananya Singh',     26, 'ananya@example.com'),
('C007', 'Rohit Verma',      38, 'rohit@example.com'),
('C008', 'Kavya Reddy',      33, 'kavya@example.com'),
('C009', 'Siddharth Joshi',  41, 'sid@example.com'),
('C010', 'Meera Iyer',       29, 'meera@example.com'),
('C011', 'Aditya Kumar',     36, 'aditya@example.com'),
('C012', 'Pooja Gupta',      44, 'pooja@example.com'),
('C013', 'Rahul Banerjee',   27, 'rahul@example.com'),
('C014', 'Divya Nair',       39, 'divya@example.com'),
('C015', 'Karan Malhotra',   48, 'karan@example.com'),
('C016', 'Shruti Pillai',    32, 'shruti@example.com'),
('C017', 'Nikhil Chopra',    55, 'nikhil@example.com'),
('C018', 'Tanvi Shah',       24, 'tanvi@example.com'),
('C019', 'Manish Tiwari',    43, 'manish@example.com'),
('C020', 'Lakshmi Menon',    37, 'lakshmi@example.com');