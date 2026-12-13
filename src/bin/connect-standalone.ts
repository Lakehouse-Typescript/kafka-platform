#!/usr/bin/env node
import { runKafkaConnectWorkerCommand } from './connect-worker.js';

runKafkaConnectWorkerCommand('standalone', process.argv.slice(2));
