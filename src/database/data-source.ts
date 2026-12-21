import 'dotenv/config';
import 'reflect-metadata';
import { DataSource } from 'typeorm';

// Used only by the TypeORM CLI (npm run migration:*). The application itself connects
// through src/common/database/database.module.ts and never runs migrations on startup.
const AppDataSource = new DataSource({
  type: 'postgres',
  host: process.env.POSTGRES_HOST,
  port: Number(process.env.POSTGRES_PORT || 5432),
  username: process.env.POSTGRES_USERNAME,
  password: process.env.POSTGRES_PASSWORD,
  database: process.env.POSTGRES_DATABASE,
  synchronize: false,
  logging: false,
  entities: [],
  migrations: [__dirname + '/../migrations/*.{ts,js}'],
});

export default AppDataSource;
