import { Module } from '@nestjs/common';
import { AppController } from './app.controller';
import { AppService } from './app.service';
import { NatsPublisherService } from './jetstream/jetstream.service';

@Module({
  controllers: [AppController],
  providers: [AppService, NatsPublisherService],
})
export class AppModule {}
