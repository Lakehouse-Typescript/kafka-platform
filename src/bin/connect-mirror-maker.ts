#!/usr/bin/env node
import { runKafkaConnectWorkerCommand } from './connect-worker.js';

runKafkaConnectWorkerCommand('mirror-maker', process.argv.slice(2));
