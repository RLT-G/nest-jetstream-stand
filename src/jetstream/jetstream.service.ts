import { Injectable, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { randomUUID } from 'crypto';
import {
  AckPolicy,
  connect,
  JetStreamClient,
  JetStreamManager,
  NatsConnection,
  headers,
  StreamConfig,
  StringCodec,
  MsgHdrs,
} from 'nats';

const STREAM = 'stream';
const REPLY_STREAM = 'stream_reply';

@Injectable()
export class NatsPublisherService implements OnModuleInit, OnModuleDestroy {
  private nc!: NatsConnection;
  private js!: JetStreamClient;
  private jsm!: JetStreamManager;
  private readonly sc = StringCodec();

  async onModuleInit() {
    this.nc = await connect({
      servers: process.env.NATS_URL ?? 'nats://localhost:4224',
    });

    this.js = this.nc.jetstream();

    this.jsm = await this.nc.jetstreamManager();

    await this.createOrUpdateStream({
      name: STREAM,
      subjects: [`${STREAM}.>`],
    });

    await this.createOrUpdateStream({
      name: REPLY_STREAM,
      subjects: [`${REPLY_STREAM}.>`],
    });
  }

  async onModuleDestroy() {
    await this.nc.drain();
    await this.nc.close();
  }

  async publish(subject: string, data: unknown, hdrs?: MsgHdrs): Promise<void> {
    const payload = this.sc.encode(JSON.stringify(data));
    await this.js.publish(`${STREAM}.${subject}`, payload, { headers: hdrs });
  }

  async request<T>(
    subject: string,
    data: unknown,
    timeout: number = 5_000,
  ): Promise<T> {
    const correlationId = randomUUID();
    const replySubject = `${REPLY_STREAM}.${correlationId}`;
    const durableName = `reply-${correlationId}`;

    await this.jsm.consumers.add(REPLY_STREAM, {
      durable_name: durableName,
      filter_subject: replySubject,
      ack_policy: AckPolicy.Explicit,
      max_deliver: 1,
    });

    const consumer = await this.js.consumers.get(REPLY_STREAM, durableName);
    const messages = await consumer.consume({ max_messages: 1 });

    const hdrs = headers();
    hdrs.set('replyTo', replySubject);

    await this.publish(subject, data, hdrs);

    const cleanup = () =>
      this.jsm.consumers.delete(REPLY_STREAM, durableName).catch();

    return new Promise<T>((resolve, reject) => {
      const timer = setTimeout(() => {
        void messages.close();
        void cleanup();
        reject(
          new Error(
            `request timeout: no reply for ${subject} after ${timeout}ms`,
          ),
        );
      }, timeout);

      (async () => {
        for await (const msg of messages) {
          clearTimeout(timer);
          msg.ack();
          void cleanup();
          resolve(JSON.parse(this.sc.decode(msg.data)) as T);
          return;
        }
      })().catch((err) => {
        clearTimeout(timer);
        void cleanup();
        reject(err as Error);
      });
    });
  }

  private async createOrUpdateStream(
    config: Partial<StreamConfig>,
  ): Promise<void> {
    try {
      await this.jsm.streams.info(config.name!);
    } catch {
      await this.jsm.streams.add(config);
    }
  }
}
