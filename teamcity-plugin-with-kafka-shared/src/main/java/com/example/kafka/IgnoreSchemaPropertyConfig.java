package com.example.kafka;

import com.fasterxml.jackson.annotation.JsonIgnore;

abstract class IgnoreSchemaPropertyConfig {
    // You have to use the correct package for JsonIgnore,
    // fasterxml or codehaus
    @JsonIgnore
    abstract void getClassSchema();

    @JsonIgnore
    abstract void getSpecificData();

    @JsonIgnore
    abstract void get();

    @JsonIgnore
    abstract void getSchema();
}
