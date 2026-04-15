import { Injectable } from '@nestjs/common';
import { NatsPublisherService } from './jetstream/jetstream.service';
import { IRequestValueResponse } from './types/types';

@Injectable()
export class AppService {
  constructor(private readonly publisher: NatsPublisherService) {}

  async publishValue(id: string): Promise<void> {
    await this.publisher.publish('value.publish', { id });
  }

  async requestValue(id: string): Promise<IRequestValueResponse> {
    const response = await this.publisher.request<IRequestValueResponse>(
      'value.request',
      {
        id,
      },
      15_000,
    );

    return response;
  }
}
