import type { NextFunction, Request, Response } from 'express';

export interface AppError extends Error {
  statusCode?: number;
  isOperational?: boolean;
}

export function errorMiddleware(
  error: AppError,
  _req: Request,
  res: Response,
  _next: NextFunction,
): void {
  const statusCode = error.statusCode ?? 500;
  const message = error.isOperational === true ? error.message : 'Internal server error';

  console.error(`[ERROR] ${statusCode}: ${error.message}`);

  if (!res.headersSent) {
    res.status(statusCode).json({ error: message });
  }
}
