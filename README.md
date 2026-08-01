# Kafka Order Processing System

A distributed event-driven backend application built using **Java 21**, **Apache Kafka (KRaft mode)**, **PostgreSQL**, and **Docker**. This project demonstrates how asynchronous messaging enables independent services to communicate efficiently in modern backend architectures.

---

## Technology Stack

* Java 21
* Apache Kafka (KRaft Mode)
* Maven
* PostgreSQL (Docker)
* Jackson (JSON Serialization & Deserialization)

---

## About the Project

This project simulates a real-world order processing workflow commonly used in large-scale e-commerce platforms.

When a customer places an order, multiple backend operations need to be executed, including:

* Processing the order
* Updating inventory records
* Storing audit logs
* Sending notifications

Rather than executing these tasks one after another, the system uses Apache Kafka to publish order events that are consumed independently by different services. This event-driven architecture allows each service to process its work asynchronously, improving scalability, responsiveness, and fault tolerance.

The project demonstrates how Kafka can be integrated with a Java backend to build loosely coupled, scalable, and production-inspired distributed systems.

---
