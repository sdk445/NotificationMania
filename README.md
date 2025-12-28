# NotifyM - Distributed Notification System

A distributed notification system using Node.js worker threads, SharedArrayBuffer for atomic operations, and Uint8Array for efficient data handling.

## Features
Distributed job processing across multiple workers
binary data serialization
Producer with configurable job generation
Email, SMS, Push, Webhook

## Architecture
```
 Producer -> SharedArrayBuffer Queue -> workers
 Thread-safe with Atomics

```
contains simulated heavy task