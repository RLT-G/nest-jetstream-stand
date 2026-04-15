import { Server, CustomTransportStrategy } from '@nestjs/microservices';
import {
  AckPolicy,
  connect,
  JetStreamClient,
  JetStreamManager,
  JsMsg,
  NatsConnection,
  StreamConfig,
  StringCodec,
} from 'nats';

const STREAM = 'stream';
const REPLY_STREAM = 'stream_reply';

export class JetStreamServer extends Server implements CustomTransportStrategy {
  private nc!: NatsConnection;
  private js!: JetStreamClient;
  private jsm!: JetStreamManager;
  private readonly sc = StringCodec();

  async listen(callback: () => void): Promise<void> {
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

    for (const [pattern] of this.messageHandlers) {
      const durable = pattern.replace(/\./g, '_');
      const subject = `${STREAM}.${pattern}`;

      try {
        await this.jsm.consumers.info(STREAM, durable);
      } catch {
        await this.jsm.consumers.add(STREAM, {
          durable_name: durable,
          filter_subject: subject,
          ack_policy: AckPolicy.Explicit,
        });
      }

      const consumer = await this.js.consumers.get(STREAM, durable);
      const messages = await consumer.consume();
      void this.processMessages(pattern, messages);
    }

    callback();
  }

  private async processMessages(
    pattern: string,
    messages: AsyncIterable<JsMsg>,
  ): Promise<void> {
    const handler = this.messageHandlers.get(pattern);
    if (!handler) return;

    for await (const msg of messages) {
      try {
        const raw = this.sc.decode(msg.data);
        const data = JSON.parse(raw) as unknown;
        const replyTo = msg.headers?.get('replyTo');
        const result: unknown = await handler(data);

        if (replyTo) {
          await this.js.publish(
            replyTo,
            this.sc.encode(JSON.stringify(result)),
          );
        }

        msg.ack();
      } catch (err) {
        this.logger.error(err);
        msg.nak();
      }
    }
  }

  async close(): Promise<void> {
    if (this.nc) {
      await this.nc.drain();
    }
  }

  on<
    EventKey extends string = string,
    EventCallback extends Function = Function,
  >(_event: EventKey, _callback: EventCallback): any {
    return this;
  }

  unwrap<T>(): T {
    throw new Error('Method not implemented.');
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
