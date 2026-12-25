-- Databricks notebook source
-- Create isolated schemas for the Lakeflow pipeline.
-- Existing notebook tables in olist.bronze / olist.silver / olist.gold stay unchanged.

CREATE SCHEMA IF NOT EXISTS olist.bronze_pl;
CREATE SCHEMA IF NOT EXISTS olist.silver_pl;
CREATE SCHEMA IF NOT EXISTS olist.gold_pl;
