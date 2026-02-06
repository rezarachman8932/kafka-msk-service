import App from './app';
import logger from './utils/logger';

const app = new App();

app.start().catch((error) => {
  logger.error('Failed to start application:', error);
  process.exit(1);
});
