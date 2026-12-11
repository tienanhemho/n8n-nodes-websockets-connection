import {
	IDataObject,
	IExecuteFunctions,
	INodeExecutionData,
	INodeType,
	INodeTypeDescription,
	NodeOperationError,
} from 'n8n-workflow';
// @ts-ignore
import WebSocket from 'ws';
import { resolveWebSocketAuth } from '../WebsocketsNode/authHelper';
import {
	buildWebSocketUrl,
	parseSubprotocols,
	webSocketManager,
} from '../WebsocketsNode/WebSocketManager';

function openOneShotSocket(
	url: string,
	headers: Record<string, string>,
	subprotocols: string[] | undefined,
	ignoreSslIssues: boolean,
	timeoutMs: number,
): Promise<WebSocket> {
	return new Promise<WebSocket>((resolve, reject) => {
		const options: WebSocket.ClientOptions = {
			headers,
			rejectUnauthorized: !ignoreSslIssues,
		};
		const ws = subprotocols ? new WebSocket(url, subprotocols, options) : new WebSocket(url, options);

		let settled = false;
		const timer = setTimeout(() => {
			if (settled) return;
			settled = true;
			ws.terminate();
			reject(new Error(`Timed out after ${timeoutMs}ms connecting to WebSocket ${url}`));
		}, timeoutMs);

		ws.once('open', () => {
			if (settled) return;
			settled = true;
			clearTimeout(timer);
			resolve(ws);
		});

		ws.once('error', (err: Error) => {
			if (settled) return;
			settled = true;
			clearTimeout(timer);
			reject(err);
		});
	});
}

export class WebsocketsSendNode implements INodeType {
	description: INodeTypeDescription = {
		displayName: 'Websockets Send Node',
		name: 'websocketsSendNode',
		group: ['transform'],
		version: 1,
		description: 'Send messages via an active WebSocket connection or a one-shot WebSocket request',
		defaults: {
			name: 'Websockets Send Node',
		},
		inputs: ['main'],
		outputs: ['main'],
		properties: [
			{
				displayName: 'Connection Mode',
				name: 'connectionMode',
				type: 'options',
				options: [
					{
						name: 'Existing Connection',
						value: 'existing',
						description: 'Send through an active Websockets Node connection by Connection ID',
					},
					{
						name: 'One-Shot Connection',
						value: 'oneShot',
						description: 'Connect, send message, optionally wait for reply, then close',
					},
				],
				default: 'existing',
				description: 'Whether to reuse an existing trigger connection or open a temporary one',
			},
			{
				displayName: 'Connection ID',
				name: 'connectionId',
				type: 'string',
				required: true,
				default: '={{ $json.connectionId }}',
				placeholder: 'my-websocket',
				displayOptions: {
					show: {
						connectionMode: ['existing'],
					},
				},
				description: 'Connection ID from Websockets Node (can be targeted from any workflow)',
			},
			{
				displayName: 'Websocket URL',
				name: 'websocketUrl',
				type: 'string',
				required: true,
				default: '',
				placeholder: 'wss://example.com/ws',
				displayOptions: {
					show: {
						connectionMode: ['oneShot'],
					},
				},
				description: 'The URL of the WebSocket server to connect to',
			},
			{
				displayName: 'Authentication',
				name: 'authentication',
				type: 'options',
				noDataExpression: true,
				displayOptions: {
					show: {
						connectionMode: ['oneShot'],
					},
				},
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
						connectionMode: ['oneShot'],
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
						connectionMode: ['oneShot'],
						authentication: ['genericCredentialType'],
					},
				},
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
				displayOptions: {
					show: {
						connectionMode: ['oneShot'],
					},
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
				displayOptions: {
					show: {
						connectionMode: ['oneShot'],
					},
				},
				description: 'Comma-separated WebSocket subprotocols (Sec-WebSocket-Protocol)',
			},
			{
				displayName: 'Connect Timeout (Ms)',
				name: 'connectTimeoutMs',
				type: 'number',
				default: 10000,
				displayOptions: {
					show: {
						connectionMode: ['oneShot'],
					},
				},
				description: 'Timeout in milliseconds while establishing the one-shot connection',
			},
			{
				displayName: 'Ignore SSL Issues',
				name: 'ignoreSslIssues',
				type: 'boolean',
				default: false,
				displayOptions: {
					show: {
						connectionMode: ['oneShot'],
					},
				},
				description: 'Whether to connect even if SSL/TLS certificate validation fails',
			},
			{
				displayName: 'Data Type',
				name: 'dataType',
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
				description: 'Format of the payload to send',
			},
			{
				displayName: 'Send Content',
				name: 'content',
				type: 'string',
				default: '',
				required: true,
				displayOptions: {
					show: {
						dataType: ['string'],
					},
				},
				description: 'Text message to send over the WebSocket',
			},
			{
				displayName: 'JSON Content',
				name: 'jsonContent',
				type: 'json',
				default: '{}',
				required: true,
				displayOptions: {
					show: {
						dataType: ['json'],
					},
				},
				description: 'JSON payload to serialize and send over the WebSocket',
			},
			{
				displayName: 'Input Binary Field',
				name: 'binaryPropertyName',
				type: 'string',
				default: 'data',
				required: true,
				displayOptions: {
					show: {
						dataType: ['binary'],
					},
				},
				description: 'Name of the binary property containing the data to send',
			},
			{
				displayName: 'Wait for Reply',
				name: 'waitForReply',
				type: 'boolean',
				default: false,
				description: 'Whether to wait for a reply message from the WebSocket server after sending',
			},
			{
				displayName: 'Reply Timeout (Ms)',
				name: 'replyTimeoutMs',
				type: 'number',
				default: 10000,
				displayOptions: {
					show: {
						waitForReply: [true],
					},
				},
				description: 'Maximum time in milliseconds to wait for a reply',
			},
			{
				displayName: 'Reply Match Pattern (Regex)',
				name: 'replyMatchPattern',
				type: 'string',
				default: '',
				placeholder: '"requestId":\\s*"123"',
				displayOptions: {
					show: {
						waitForReply: [true],
					},
				},
				description: 'Optional regex that the incoming reply must match to resolve',
			},
			{
				displayName: 'Parse Reply as JSON',
				name: 'parseReplyAsJson',
				type: 'boolean',
				default: false,
				displayOptions: {
					show: {
						waitForReply: [true],
					},
				},
				description: 'Whether to JSON.parse the received reply string (falls back to string if invalid)',
			},
		],
	};

	async execute(this: IExecuteFunctions): Promise<INodeExecutionData[][]> {
		const items = this.getInputData();
		const returnData: INodeExecutionData[] = [];

		for (let i = 0; i < items.length; i++) {
			try {
				const connectionMode = this.getNodeParameter('connectionMode', i) as string;
				const dataType = this.getNodeParameter('dataType', i) as string;
				const waitForReply = this.getNodeParameter('waitForReply', i, false) as boolean;

				let payload: string | Buffer;
				let payloadSummary: unknown;

				if (dataType === 'binary') {
					const binaryPropertyName = this.getNodeParameter('binaryPropertyName', i) as string;
					payload = await this.helpers.getBinaryDataBuffer(i, binaryPropertyName);
					payloadSummary = `[Binary ${payload.length} bytes]`;
				} else if (dataType === 'json') {
					const jsonContent = this.getNodeParameter('jsonContent', i);
					if (typeof jsonContent === 'string') {
						const parsed = JSON.parse(jsonContent);
						payload = JSON.stringify(parsed);
						payloadSummary = parsed;
					} else {
						payload = JSON.stringify(jsonContent);
						payloadSummary = jsonContent;
					}
				} else {
					const content = this.getNodeParameter('content', i) as string;
					payload = content;
					payloadSummary = content;
				}

				let replyValue: unknown;
				const outputJson: IDataObject = {
					sent: true,
					connectionMode,
					dataType,
					payload: payloadSummary as IDataObject,
					timestamp: new Date().toISOString(),
				};

				const replyTimeoutMs = waitForReply
					? (this.getNodeParameter('replyTimeoutMs', i, 10000) as number)
					: 10000;
				const replyMatchPattern = waitForReply
					? ((this.getNodeParameter('replyMatchPattern', i, '') as string).trim() || undefined)
					: undefined;
				const parseReplyAsJson = waitForReply
					? (this.getNodeParameter('parseReplyAsJson', i, false) as boolean)
					: false;

				if (connectionMode === 'oneShot') {
					const rawWebsocketUrl = this.getNodeParameter('websocketUrl', i) as string;
					const authentication = this.getNodeParameter('authentication', i, 'none') as string;
					const nodeCredentialType =
						authentication === 'predefinedCredentialType'
							? (this.getNodeParameter('nodeCredentialType', i, '') as string)
							: undefined;
					const genericAuthType =
						authentication === 'genericCredentialType'
							? (this.getNodeParameter('genericAuthType', i, '') as string)
							: undefined;
					const headersParameter = this.getNodeParameter('headers', i, {}) as {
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
					const resolvedAuth = await resolveWebSocketAuth(this, {
						authentication,
						nodeCredentialType,
						genericAuthType,
						itemIndex: i,
					});
					const headers: Record<string, string> = {
						...resolvedAuth.headers,
						...staticHeaders,
					};
					const websocketUrl = buildWebSocketUrl(rawWebsocketUrl, resolvedAuth.queryParams);
					const subprotocolsRaw = this.getNodeParameter('subprotocols', i, '') as string;
					const connectTimeoutMs = this.getNodeParameter('connectTimeoutMs', i, 10000) as number;
					const ignoreSslIssues = this.getNodeParameter('ignoreSslIssues', i, false) as boolean;

					const ws = await openOneShotSocket(
						websocketUrl,
						headers,
						parseSubprotocols(subprotocolsRaw),
						ignoreSslIssues,
						connectTimeoutMs,
					);

					try {
						const replyPromise = waitForReply
							? webSocketManager.waitForReply(ws, {
									timeoutMs: replyTimeoutMs,
									matchPattern: replyMatchPattern,
								})
							: undefined;

						ws.send(payload);

						if (replyPromise) {
							replyValue = await replyPromise;
						}
					} finally {
						if (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) {
							ws.close();
						}
					}

					outputJson.websocketUrl = websocketUrl;
				} else {
					const connectionId = (this.getNodeParameter('connectionId', i) as string).trim();
					if (!connectionId) {
						throw new NodeOperationError(
							this.getNode(),
							'Connection ID is required in Existing Connection mode',
							{ itemIndex: i },
						);
					}

					const socket = webSocketManager.get(connectionId);
					if (!socket) {
						throw new NodeOperationError(
							this.getNode(),
							`No active WebSocket connection found for Connection ID "${connectionId}"`,
							{ itemIndex: i },
						);
					}

					const replyPromise = waitForReply
						? webSocketManager.waitForReply(socket, {
								timeoutMs: replyTimeoutMs,
								matchPattern: replyMatchPattern,
							})
						: undefined;

					webSocketManager.send(connectionId, payload);

					if (replyPromise) {
						replyValue = await replyPromise;
					}

					outputJson.connectionId = connectionId;
				}

				if (waitForReply && replyValue !== undefined) {
					if (parseReplyAsJson && typeof replyValue === 'string') {
						try {
							outputJson.reply = JSON.parse(replyValue);
						} catch {
							outputJson.reply = replyValue;
						}
					} else {
						outputJson.reply = replyValue as IDataObject;
					}
				}

				returnData.push({
					json: outputJson,
					pairedItem: { item: i },
				});
			} catch (error) {
				if (this.continueOnFail()) {
					returnData.push({
						json: {
							sent: false,
							error: (error as Error).message,
						},
						pairedItem: { item: i },
					});
					continue;
				}
				if (error instanceof NodeOperationError) {
					throw error;
				}
				throw new NodeOperationError(this.getNode(), error as Error, { itemIndex: i });
			}
		}

		return [returnData];
	}
}
