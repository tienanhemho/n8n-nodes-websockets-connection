// @ts-ignore
import WebSocket from 'ws';

export interface IWaitForReplyOptions {
	timeoutMs: number;
	matchPattern?: string;
}

class WebSocketManager {
	private connections = new Map<string, WebSocket>();

	register(connectionId: string, socket: WebSocket): void {
		this.connections.set(connectionId, socket);
	}

	get(connectionId: string): WebSocket | undefined {
		return this.connections.get(connectionId);
	}

	unregister(connectionId: string, expectedSocket?: WebSocket): void {
		if (!expectedSocket || this.connections.get(connectionId) === expectedSocket) {
			this.connections.delete(connectionId);
		}
	}

	listConnectionIds(): string[] {
		return Array.from(this.connections.keys());
	}

	send(connectionId: string, payload: string | Buffer): WebSocket {
		const socket = this.connections.get(connectionId);
		if (!socket) {
			throw new Error(
				`No active WebSocket connection found for connectionId "${connectionId}". Available connections: [${this.listConnectionIds().join(', ')}]`,
			);
		}
		if (socket.readyState !== WebSocket.OPEN) {
			throw new Error(
				`WebSocket connection "${connectionId}" is not open (readyState: ${socket.readyState})`,
			);
		}
		socket.send(payload);
		return socket;
	}

	waitForReply(socket: WebSocket, options: IWaitForReplyOptions): Promise<string> {
		const { timeoutMs, matchPattern } = options;
		const regex = matchPattern ? new RegExp(matchPattern) : undefined;

		return new Promise<string>((resolve, reject) => {
			let settled = false;

			const cleanup = () => {
				clearTimeout(timer);
				socket.removeListener('message', onMessage);
				socket.removeListener('close', onClose);
				socket.removeListener('error', onError);
			};

			const onMessage = (rawData: WebSocket.RawData) => {
				const text = Buffer.isBuffer(rawData)
					? rawData.toString('utf8')
					: Array.isArray(rawData)
						? Buffer.concat(rawData).toString('utf8')
						: typeof rawData === 'string'
							? rawData
							: Buffer.from(rawData as ArrayBuffer).toString('utf8');

				if (regex && !regex.test(text)) {
					return;
				}
				settled = true;
				cleanup();
				resolve(text);
			};

			const onClose = (code: number) => {
				if (settled) return;
				settled = true;
				cleanup();
				reject(new Error(`WebSocket closed (code ${code}) while waiting for reply`));
			};

			const onError = (err: Error) => {
				if (settled) return;
				settled = true;
				cleanup();
				reject(err);
			};

			const timer = setTimeout(() => {
				if (settled) return;
				settled = true;
				cleanup();
				reject(new Error(`Timed out after ${timeoutMs}ms waiting for WebSocket reply`));
			}, timeoutMs);

			socket.on('message', onMessage);
			socket.once('close', onClose);
			socket.once('error', onError);
		});
	}
}

export const webSocketManager = new WebSocketManager();

export function buildWebSocketUrl(
	baseUrl: string,
	queryParams?: Array<{ name: string; value: string }>,
): string {
	if (!queryParams || queryParams.length === 0) {
		return baseUrl;
	}
	const url = new URL(baseUrl);
	for (const param of queryParams) {
		if (param.name) {
			url.searchParams.append(param.name, param.value ?? '');
		}
	}
	return url.toString();
}

export function parseSubprotocols(raw?: string): string[] | undefined {
	if (!raw) return undefined;
	const list = raw
		.split(',')
		.map((item) => item.trim())
		.filter(Boolean);
	return list.length > 0 ? list : undefined;
}
