export enum JobType {
    EMAIL = 1,
    SMS = 2,
    PUSH = 3,
    WEBHOOK = 4
}

export enum Priority {
    LOW = 1,
    MEDIUM = 2,
    HIGH = 3,
    URGENT = 4
}

export interface Config {
    MAX_JOBS: number;
    JOB_SIZE: number;
    WORKER_COUNT: number;
    JOB_GENERATION_INTERVAL: number;
}

export const config: Config = {
    MAX_JOBS: 100,
    JOB_SIZE: 256,
    WORKER_COUNT: 4,
    JOB_GENERATION_INTERVAL: 1000
};
