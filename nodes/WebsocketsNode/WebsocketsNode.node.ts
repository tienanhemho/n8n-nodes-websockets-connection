import {
	IDataObject,
	INodeExecutionData,
	INodeType,
	INodeTypeDescription,
	ITriggerFunctions,
	ITriggerResponse,
	NodeOperationError,
} from 'n8n-workflow';
// @ts-ignore
import WebSocket from 'ws';
import { resolveWebSocketAuth } from './authHelper';
import { buildWebSocketUrl, parseSubprotocols, webSocketManager } from './WebSocketManager';

export class WebsocketsNode implements INodeType {
	description: INodeTypeDescription = {
		displayName: 'Websockets Node',
		name: 'websocketsNode',
		group: ['trigger'],
		version: 2,
		description: 'Listen to WebSocket events with auto-reconnect, heartbeat, and connection registry',
		defaults: {
			name: 'Websockets Node',
		},
		// eslint-disable-next-line n8n-nodes-base/node-class-description-inputs-wrong-regular-node
		inputs: [],
		outputs: ['main'],
		properties: [
			{
				displayName: 'Websocket URL',
				name: 'websocketUrl',
				type: 'string',
				default: '',
				placeholder: 'wss://example.com/ws',
				description: 'The URL of the WebSocket server to connect to',
				required: true,
			},
			{
				displayName: 'Connection ID',
				name: 'connectionId',
				type: 'string',
				default: '',
				placeholder: 'my-websocket',
				description:
					'Unique identifier for this WebSocket connection so Websockets Send Node can target it from anywhere. Leave empty to auto-generate from this node ID.',
			},
			{
				displayName: 'Authentication',
				name: 'authentication',
				type: 'options',
				noDataExpression: true,
				options: [
					{
						name: 'None',
						value: 'none',
					},
					{
						name: 'Predefined Credential Type',
						value: 'predefinedCredentialType',
						description:
							'Use a predefined credential such as HTTP Login Auth API (from n8n-nodes-http-login-auth) or OAuth2',
					},
					{
						name: 'Generic Credential Type',
						value: 'genericCredentialType',
						description: 'Use built-in Header Auth, Bearer Auth, Basic Auth, Query Auth, or Custom Auth',
					},
				],
				default: 'none',
			},
			{
				displayName: 'Credential Type',
				name: 'nodeCredentialType',
				type: 'credentialsSelect',
				noDataExpression: true,
				required: true,
				default: '',
				credentialTypes: ['extends:oAuth2Api', 'extends:oAuth1Api', 'has:authenticate'],
				displayOptions: {
					show: {
						authentication: ['predefinedCredentialType'],
					},
				},
			},
			{
				displayName: 'Generic Auth Type',
				name: 'genericAuthType',
				type: 'credentialsSelect',
				required: true,
				default: '',
				credentialTypes: ['has:genericAuth'],
				displayOptions: {
					show: {
						authentication: ['genericCredentialType'],
					},
				},
			},
			{
				displayName: 'Emit Events',
				name: 'emitEvents',
				type: 'multiOptions',
				options: [
					{
						name: 'Close',
						value: 'close',
					},
					{
						name: 'Error',
						value: 'error',
					},
					{
						name: 'Message',
						value: 'message',
					},
					{
						name: 'Open',
						value: 'open',
					},
				],
				default: ['message', 'open', 'close'],
				description: 'Which WebSocket lifecycle events should trigger this workflow',
			},
			{
				displayName: 'Return Data Type',
				name: 'returnDataType',
				type: 'options',
				options: [
					{
						name: 'Binary',
						value: 'binary',
					},
					{
						name: 'JSON',
						value: 'json',
					},
					{
						name: 'String',
						value: 'string',
					},
				],
				default: 'string',
				description: 'Format of incoming message data',
			},
			{
				displayName: 'On Invalid JSON',
				name: 'onInvalidJson',
				type: 'options',
				displayOptions: {
					show: {
						returnDataType: ['json'],
					},
				},
				options: [
					{
						name: 'Fallback to String',
						value: 'fallbackToString',
						description: 'Emit raw string if message is not valid JSON',
					},
					{
						name: 'Ignore Message',
						value: 'ignore',
						description: 'Silently skip messages that are not valid JSON',
					},
					{
						name: 'Throw Error',
						value: 'error',
						description: 'Emit a workflow error when JSON parsing fails',
					},
				],
				default: 'fallbackToString',
				description: 'How to handle incoming messages that fail JSON.parse',
			},
			{
				displayName: 'Ignore Message Pattern (Regex)',
				name: 'ignorePattern',
				type: 'string',
				default: '',
				placeholder: '^pong$',
				description:
					'Optional regular expression; incoming text messages matching this pattern will be ignored',
			},
			{
				displayName: 'Query Parameters',
				name: 'queryParameters',
				type: 'fixedCollection',
				typeOptions: {
					multipleValues: true,
				},
				placeholder: 'Add Query Parameter',
				default: {
					parameters: [],
				},
				options: [
					{
						name: 'parameters',
						displayName: 'Parameter',
						values: [
							{
								displayName: 'Name',
								name: 'name',
								type: 'string',
								default: '',
							},
							{
								displayName: 'Value',
								name: 'value',
								type: 'string',
								default: '',
							},
						],
					},
				],
			},
			{
				displayName: 'Websocket Headers',
				name: 'headers',
				type: 'fixedCollection',
				typeOptions: {
					multipleValues: true,
				},
				placeholder: 'Add Header',
				default: {
					parameters: [],
				},
				options: [
					{
						name: 'parameters',
						displayName: 'Parameter',
						values: [
							{
								displayName: 'Name',
								name: 'name',
								type: 'string',
								default: '',
							},
							{
								displayName: 'Value',
								name: 'value',
								type: 'string',
								default: '',
							},
						],
					},
				],
			},
			{
				displayName: 'Subprotocols',
				name: 'subprotocols',
				type: 'string',
				default: '',
				placeholder: 'graphql-ws, mqtt',
				description: 'Comma-separated WebSocket subprotocols (Sec-WebSocket-Protocol)',
			},
			{
				displayName: 'Init Send Data',
				name: 'initData',
				type: 'string',
				default: '',
				description:
					'Message to send automatically right after connecting (e.g. subscribe or auth payload). Leave empty to disable.',
			},
			{
				displayName: 'Ping Data (Text Heartbeat)',
				name: 'pingData',
				type: 'string',
				default: '',
				description: 'Text heartbeat payload sent periodically. Leave empty to disable text ping.',
			},
			{
				displayName: 'Enable Native WS Ping/Pong',
				name: 'enableNativePing',
				type: 'boolean',
				default: false,
				description:
					'Whether to send WebSocket protocol-level ping frames and reconnect if no pong is received',
			},
			{
				displayName: 'Ping Interval (Seconds)',
				name: 'pingTimerSeconds',
				type: 'number',
				default: 60,
				description: 'Interval in seconds for text heartbeat and/or native WebSocket ping frames',
			},
			{
				displayName: 'Pong Timeout (Seconds)',
				name: 'pongTimeoutSeconds',
				type: 'number',
				default: 10,
				displayOptions: {
					show: {
						enableNativePing: [true],
					},
				},
				description:
					'How long to wait for a native pong response before terminating and reconnecting',
			},
			{
				displayName: 'Max Reconnect Attempts',
				name: 'maxReConnectTimes',
				type: 'number',
				default: 5,
				description: 'Maximum reconnect attempts (-1 for unlimited, 0 to disable reconnect)',
			},
			{
				displayName: 'Reconnect Base Delay (Ms)',
				name: 'reconnectDelayMs',
				type: 'number',
				default: 1000,
				description: 'Initial delay in milliseconds before reconnecting (uses exponential backoff)',
			},
			{
				displayName: 'Reconnect Max Delay (Ms)',
				name: 'maxReconnectDelayMs',
				type: 'number',
				default: 30000,
				description: 'Maximum backoff delay in milliseconds between reconnect attempts',
			},
			{
				displayName: 'Ignore SSL Issues',
				name: 'ignoreSslIssues',
				type: 'boolean',
				default: false,
				description: 'Whether to connect even if SSL/TLS certificate validation fails',
			},
		],
	};

	async trigger(this: ITriggerFunctions): Promise<ITriggerResponse> {
		const rawWebsocketUrl = this.getNodeParameter('websocketUrl', '') as string;
		const customConnectionId = (this.getNodeParameter('connectionId', '') as string).trim();
		const connectionId = customConnectionId || this.getNode().id;
		const authentication = this.getNodeParameter('authentication', 'none') as string;
		const nodeCredentialType =
			authentication === 'predefinedCredentialType'
				? (this.getNodeParameter('nodeCredentialType', '') as string)
				: undefined;
		const genericAuthType =
			authentication === 'genericCredentialType'
				? (this.getNodeParameter('genericAuthType', '') as string)
				: undefined;
		const emitEvents = this.getNodeParameter('emitEvents', ['message', 'open', 'close']) as string[];
		const returnDataType = this.getNodeParameter('returnDataType', 'string') as string;
		const onInvalidJson = this.getNodeParameter('onInvalidJson', 'fallbackToString') as string;
		const ignorePatternRaw = (this.getNodeParameter('ignorePattern', '') as string).trim();
		const initData = this.getNodeParameter('initData', '') as string;
		const pingData = this.getNodeParameter('pingData', '') as string;
		const enableNativePing = this.getNodeParameter('enableNativePing', false) as boolean;
		const pingTimerSeconds = this.getNodeParameter('pingTimerSeconds', 60) as number;
		const pongTimeoutSeconds = this.getNodeParameter('pongTimeoutSeconds', 10) as number;
		const maxReConnectTimes = this.getNodeParameter('maxReConnectTimes', 5) as number;
		const reconnectDelayMs = this.getNodeParameter('reconnectDelayMs', 1000) as number;
		const maxReconnectDelayMs = this.getNodeParameter('maxReconnectDelayMs', 30000) as number;
		const ignoreSslIssues = this.getNodeParameter('ignoreSslIssues', false) as boolean;
		const subprotocolsRaw = this.getNodeParameter('subprotocols', '') as string;

		if (!rawWebsocketUrl) {
			throw new NodeOperationError(this.getNode(), 'Websocket URL is not configured');
		}

		let ignoreRegex: RegExp | undefined;
		if (ignorePatternRaw) {
			try {
				ignoreRegex = new RegExp(ignorePatternRaw);
			} catch (err) {
				throw new NodeOperationError(
					this.getNode(),
					`Invalid Ignore Message Pattern regex: ${(err as Error).message}`,
				);
			}
		}

		const queryParameter = this.getNodeParameter('queryParameters', {}) as {
			parameters?: { name: string; value: string }[];
		};
		const staticQueryParams = queryParameter.parameters ?? [];

		const headersParameter = this.getNodeParameter('headers', {}) as {
			parameters?: { name: string; value: string }[];
		};
		const staticHeaders = (headersParameter.parameters ?? []).reduce(
			(prev: Record<string, string>, current: { name: string; value: string }) => {
				if (!current.name) return prev;
				prev[current.name] = current.value;
				return prev;
			},
			{},
		);

		const subprotocols = parseSubprotocols(subprotocolsRaw);
		const isManual = this.getMode() === 'manual';

		let socket: WebSocket | null = null;
		let isConfirmClose = false;
		let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
		let pingTimer: ReturnType<typeof setInterval> | null = null;
		let pongTimer: ReturnType<typeof setTimeout> | null = null;

		const clearTimers = () => {
			if (pingTimer) {
				clearInterval(pingTimer);
				pingTimer = null;
			}
			if (pongTimer) {
				clearTimeout(pongTimer);
				pongTimer = null;
			}
			if (reconnectTimer) {
				clearTimeout(reconnectTimer);
				reconnectTimer = null;
			}
		};

		const run = async (reconnectTimes = 0) => {
			if (isConfirmClose) return;

			const resolvedAuth = await resolveWebSocketAuth(this, {
				authentication,
				nodeCredentialType,
				genericAuthType,
				forceRefresh: reconnectTimes > 0,
			});

			const mergedHeaders: Record<string, string> = {
				...resolvedAuth.headers,
				...staticHeaders,
			};
			const websocketUrl = buildWebSocketUrl(rawWebsocketUrl, [
				...resolvedAuth.queryParams,
				...staticQueryParams,
			]);

			const wsOptions: WebSocket.ClientOptions = {
				headers: mergedHeaders,
				rejectUnauthorized: !ignoreSslIssues,
			};

			const currentSocket = subprotocols
				? new WebSocket(websocketUrl, subprotocols, wsOptions)
				: new WebSocket(websocketUrl, wsOptions);
			socket = currentSocket;

			const toBuffer = (raw: WebSocket.RawData): Buffer => {
				if (Buffer.isBuffer(raw)) return raw;
				if (Array.isArray(raw)) return Buffer.concat(raw);
				if (typeof raw === 'string') return Buffer.from(raw, 'utf8');
				return Buffer.from(raw as ArrayBuffer);
			};

			currentSocket.on('pong', () => {
				if (pongTimer) {
					clearTimeout(pongTimer);
					pongTimer = null;
				}
			});

			currentSocket.on('message', async (rawData: WebSocket.RawData) => {
				if (!emitEvents.includes('message')) {
					return;
				}

				const buffer = toBuffer(rawData);
				const textData = buffer.toString('utf8');

				if (ignoreRegex && ignoreRegex.test(textData)) {
					return;
				}

				const timestamp = new Date().toISOString();

				if (returnDataType === 'binary') {
					const binaryData = await this.helpers.prepareBinaryData(buffer, 'message.bin');
					const item: INodeExecutionData = {
						json: {
							event: 'message',
							connectionId,
							timestamp,
						},
						binary: {
							data: binaryData,
						},
					};
					this.emit([[item]]);
				} else {
					let parsedData: unknown = textData;
					if (returnDataType === 'json') {
						try {
							parsedData = JSON.parse(textData);
						} catch (parseErr) {
							if (onInvalidJson === 'ignore') {
								return;
							}
							if (onInvalidJson === 'error') {
								this.emitError(
									new Error(`Failed to parse WebSocket message as JSON: ${(parseErr as Error).message}`),
								);
								return;
							}
							parsedData = textData;
						}
					}

					const resultData: IDataObject = {
						event: 'message',
						connectionId,
						data: parsedData as IDataObject,
						timestamp,
					};
					this.emit([this.helpers.returnJsonArray([resultData])]);
				}

				if (isManual) {
					isConfirmClose = true;
					currentSocket.terminate();
				}
			});

			currentSocket.on('open', async () => {
				// Reset reconnect counter once connected
				reconnectTimes = 0;
				webSocketManager.register(connectionId, currentSocket);

				if (emitEvents.includes('open')) {
					const resultData: IDataObject = {
						event: 'open',
						connectionId,
						timestamp: new Date().toISOString(),
					};
					this.emit([this.helpers.returnJsonArray([resultData])]);
				}

				if (initData) {
					currentSocket.send(initData);
				}

				const intervalMs = Math.max(1, pingTimerSeconds) * 1000;
				if (pingData || enableNativePing) {
					pingTimer = setInterval(() => {
						if (currentSocket.readyState !== WebSocket.OPEN) {
							return;
						}
						if (pingData) {
							currentSocket.send(pingData);
						}
						if (enableNativePing) {
							currentSocket.ping();
							if (pongTimer) {
								clearTimeout(pongTimer);
							}
							pongTimer = setTimeout(() => {
								if (currentSocket.readyState === WebSocket.OPEN) {
									currentSocket.terminate();
								}
							}, Math.max(1, pongTimeoutSeconds) * 1000);
						}
					}, intervalMs);
				}
			});

			currentSocket.on('error', (error: Error) => {
				if (pingTimer) {
					clearInterval(pingTimer);
					pingTimer = null;
				}
				if (pongTimer) {
					clearTimeout(pongTimer);
					pongTimer = null;
				}

				if (isConfirmClose) {
					return;
				}

				if (emitEvents.includes('error')) {
					const resultData: IDataObject = {
						event: 'error',
						connectionId,
						error: error.message,
						timestamp: new Date().toISOString(),
					};
					this.emit([this.helpers.returnJsonArray([resultData])]);
				} else {
					this.emitError(new Error(`WebSocket connection error: ${error.message}`));
				}
			});

			currentSocket.on('close', (code: number, reason: Buffer) => {
				if (pingTimer) {
					clearInterval(pingTimer);
					pingTimer = null;
				}
				if (pongTimer) {
					clearTimeout(pongTimer);
					pongTimer = null;
				}

				webSocketManager.unregister(connectionId, currentSocket);

				if (emitEvents.includes('close')) {
					const resultData: IDataObject = {
						event: 'close',
						connectionId,
						code,
						reason: reason ? reason.toString('utf8') : '',
						timestamp: new Date().toISOString(),
					};
					this.emit([this.helpers.returnJsonArray([resultData])]);
				}

				if (isConfirmClose) {
					return;
				}

				const shouldReconnect =
					maxReConnectTimes === -1 || (maxReConnectTimes > 0 && reconnectTimes < maxReConnectTimes);

				if (shouldReconnect) {
					const nextAttempt = reconnectTimes + 1;
					const baseDelay = Math.max(100, reconnectDelayMs);
					const maxDelay = Math.max(baseDelay, maxReconnectDelayMs);
					const exponentialDelay = Math.min(baseDelay * Math.pow(2, reconnectTimes), maxDelay);
					// Add small jitter (0% - 20%) to prevent thundering herd
					const jitter = Math.floor(exponentialDelay * Math.random() * 0.2);
					const delay = Math.min(exponentialDelay + jitter, maxDelay);

					reconnectTimer = setTimeout(() => {
						reconnectTimer = null;
						void run(nextAttempt);
					}, delay);
				}
			});
		};

		const closeFunction = async () => {
			isConfirmClose = true;
			clearTimers();
			if (!socket) return;
			webSocketManager.unregister(connectionId, socket);
			try {
				const ready = socket.readyState;
				if (ready === WebSocket.CONNECTING || ready === WebSocket.OPEN) {
					socket.close();
				}
			} catch {
				// Ignore errors during shutdown
			}
		};

		await run();

		return {
			closeFunction,
		};
	}
}
