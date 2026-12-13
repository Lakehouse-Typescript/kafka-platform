#!/usr/bin/env node
import { runKafkaConnectWorkerCommand } from './connect-worker.js';

runKafkaConnectWorkerCommand('distributed', process.argv.slice(2));
