import { config } from './config';

export interface Job {
    type: number;
    priority: number;
    payload: any;
}

export class JobQueue {
    private buffer: SharedArrayBuffer;
    private view: Uint8Array;
    private int32View: Int32Array;
    private jobSize: number;
    private maxJobs: number;

    // Memory layout offsets
    private readonly READ_INDEX = 0;
    private readonly WRITE_INDEX = 1;
    private readonly JOB_COUNT = 2;
    private readonly MAX_JOBS = 3;
    private readonly HEADER_SIZE = 16; // 4 * 4 bytes

    constructor(sharedBuffer: SharedArrayBuffer) {
        this.buffer = sharedBuffer;
        this.view = new Uint8Array(this.buffer);
        this.int32View = new Int32Array(this.buffer);
        this.jobSize = config.JOB_SIZE;
        this.maxJobs = config.MAX_JOBS;
    }

    init(): void {
        Atomics.store(this.int32View, this.READ_INDEX, 0);
        Atomics.store(this.int32View, this.WRITE_INDEX, 0);
        Atomics.store(this.int32View, this.JOB_COUNT, 0);
        Atomics.store(this.int32View, this.MAX_JOBS, this.maxJobs);
    }

    private serializeJob(job: Job): Uint8Array {
        const jobData = new Uint8Array(this.jobSize);

        // Job structure:
        // [0] = job type
        // [1] = priority
        // [2-5] = timestamp
        // [6-9] = payload length
        // [10+] = payload

        jobData[0] = job.type;
        jobData[1] = job.priority;

        // Timestamp 
        const timestamp = Date.now();
        jobData[2] = (timestamp >> 24) & 0xFF;
        jobData[3] = (timestamp >> 16) & 0xFF;
        jobData[4] = (timestamp >> 8) & 0xFF;
        jobData[5] = timestamp & 0xFF;

        // Payload
        const payload = JSON.stringify(job.payload);
        const payloadBytes = new TextEncoder().encode(payload);
        const payloadLength = Math.min(payloadBytes.length, this.jobSize - 10);

        jobData[6] = (payloadLength >> 24) & 0xFF;
        jobData[7] = (payloadLength >> 16) & 0xFF;
        jobData[8] = (payloadLength >> 8) & 0xFF;
        jobData[9] = payloadLength & 0xFF;

        jobData.set(payloadBytes.slice(0, payloadLength), 10);
        // console.log(jobData)
        return jobData;

    }

    private deserializeJob(jobData: Uint8Array): Job {
        const type = jobData[0];
        const priority = jobData[1];

        const payloadLength = (jobData[6] << 24) | (jobData[7] << 16) | (jobData[8] << 8) | jobData[9];

        // Reconstruct payload
        const payloadBytes = jobData.slice(10, 10 + payloadLength);
        const payloadString = new TextDecoder().decode(payloadBytes);
        const payload = JSON.parse(payloadString);

        return {
            type,
            priority,
            payload
        };
    }

    enqueue(job: Job): boolean {
        const count = Atomics.load(this.int32View, this.JOB_COUNT);
        if (count >= this.maxJobs) {
            return false;
        }

        const jobData = this.serializeJob(job);

        const writeIndex = Atomics.load(this.int32View, this.WRITE_INDEX);
        const nextWriteIndex = (writeIndex + 1) % this.maxJobs;

        // Calculate offset in buffer
        const offset = this.HEADER_SIZE + (writeIndex * this.jobSize);

        this.view.set(jobData, offset);

        Atomics.store(this.int32View, this.WRITE_INDEX, nextWriteIndex);
        Atomics.add(this.int32View, this.JOB_COUNT, 1);

        Atomics.notify(this.int32View, this.JOB_COUNT, 1);

        return true;
    }

    dequeue(): Job | null {
        const count = Atomics.load(this.int32View, this.JOB_COUNT);
        if (count === 0) {
            return null;
        }

        const oldCount = count;
        const newCount = count - 1;
        const result = Atomics.compareExchange(this.int32View, this.JOB_COUNT, oldCount, newCount);

        if (result !== oldCount) {
            return this.dequeue();
        }

        const readIndex = Atomics.load(this.int32View, this.READ_INDEX);
        const nextReadIndex = (readIndex + 1) % this.maxJobs;

        // Calculate offset in buffer
        const offset = this.HEADER_SIZE + (readIndex * this.jobSize);

        const jobData = this.view.slice(offset, offset + this.jobSize);

        Atomics.store(this.int32View, this.READ_INDEX, nextReadIndex);

        return this.deserializeJob(jobData);
    }

    isEmpty(): boolean {
        return Atomics.load(this.int32View, this.JOB_COUNT) === 0;
    }

    isFull(): boolean {
        return Atomics.load(this.int32View, this.JOB_COUNT) >= this.maxJobs;
    }

    size(): number {
        return Atomics.load(this.int32View, this.JOB_COUNT);
    }
}
