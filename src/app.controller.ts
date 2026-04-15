import { Controller, Get, Param } from '@nestjs/common';
import { MessagePattern, Payload } from '@nestjs/microservices';
import { AppService } from './app.service';
import { IRequestValueResponse } from './types/types';

@Controller()
export class AppController {
  constructor(private readonly appService: AppService) {}

  @Get('value/publish/:id')
  async publishValue(@Param('id') id: string) {
    await this.appService.publishValue(id);
    return { status: 'published', id };
  }

  @MessagePattern('value.publish')
  handlePublishValue(@Payload() data: { id: string }) {
    console.log('[JetStream] received value.publish:', data);
  }

  @Get('value/request/:id')
  async requestValue(@Param('id') id: string) {
    const response: IRequestValueResponse =
      await this.appService.requestValue(id);

    return response;
  }

  @MessagePattern('value.request')
  handleRequestValue(@Payload() data: { id: string }) {
    console.log('[JetStream] received value.request:', data);

    const response: IRequestValueResponse = {
      id: data.id,
      title: 'Processed by JetStream consumer (request)',
    };

    return response;
  }
}
