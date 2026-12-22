-- Run once in an empty MySQL database named relations.
CREATE TABLE customers (customer_id VARCHAR(16) PRIMARY KEY);
CREATE TABLE accounts (account_id VARCHAR(16) PRIMARY KEY, customer_id VARCHAR(16), account_key BIGINT);
CREATE TABLE transactions (reference_id VARCHAR(16) PRIMARY KEY, account_id VARCHAR(16));
CREATE TABLE cards (card_id VARCHAR(16) PRIMARY KEY, account_key BIGINT);

INSERT INTO customers VALUES ('U1');
INSERT INTO accounts VALUES ('A001', 'U1', 10001), ('A002', 'U1', 10001);
INSERT INTO transactions VALUES ('T1', 'A001'), ('T2', 'A002');
INSERT INTO cards VALUES ('K1', 10001), ('K2', 10002);

CREATE TABLE cases (hospital_code VARCHAR(16), case_no VARCHAR(16), patient_id VARCHAR(16),
                    PRIMARY KEY (hospital_code, case_no));
CREATE TABLE patients (patient_id VARCHAR(16) PRIMARY KEY, patient_no VARCHAR(16));
CREATE TABLE hospital_data (record_id VARCHAR(16) PRIMARY KEY, patient_id VARCHAR(16), hospital_code VARCHAR(16));
CREATE TABLE visits (visit_id VARCHAR(16) PRIMARY KEY, patient_no VARCHAR(16));
CREATE TABLE payments (payment_id VARCHAR(16) PRIMARY KEY, patient_no VARCHAR(16), amount BIGINT);
CREATE TABLE patient_ext (ext_id VARCHAR(16) PRIMARY KEY, owner_id VARCHAR(16), tier VARCHAR(16));

INSERT INTO cases VALUES ('H1', '7', 'P1'), ('H2', '7', 'P1'), ('H1', '8', 'P2');
INSERT INTO patients VALUES ('P1', 'N1'), ('P2', 'N2');
INSERT INTO hospital_data VALUES ('R1', 'P1', 'H1'), ('R2', 'P1', 'H2');
INSERT INTO visits VALUES ('V1', 'N1'), ('V2', 'N1');
INSERT INTO payments VALUES ('M1', 'N1', 10), ('M2', 'N1', 20);
INSERT INTO patient_ext VALUES ('E1', 'P1', 'gold');
