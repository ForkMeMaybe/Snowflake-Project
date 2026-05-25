create database if not exists sales_dwh;

use database sales_dwh;

create schema if not exists source;
create schema if not exists curated;
create schema if not exists consumption;
create schema if not exists audit;
create schema if not exists common;