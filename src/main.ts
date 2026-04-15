import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { JetStreamServer } from './jetstream/jetstream.server';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);

  app.connectMicroservice({
    strategy: new JetStreamServer(),
  });

  await app.startAllMicroservices();
  await app.listen(process.env.PORT ?? 3000);

  console.log('HTTP listening on port 3000');
}

void bootstrap();
