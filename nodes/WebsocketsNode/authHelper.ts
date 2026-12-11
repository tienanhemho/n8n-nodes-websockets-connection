import type {
	ICredentialDataDecryptedObject,
	IDataObject,
	IHttpRequestHelper,
	IHttpRequestMethods,
	IHttpRequestOptions,
} from 'n8n-workflow';

export interface IResolvedWebSocketAuth {
	headers: Record<string, string>;
	queryParams: Array<{ name: string; value: string }>;
}

export interface IAuthContext {
	getCredentials: (type: string, itemIndex?: number) => Promise<ICredentialDataDecryptedObject>;
	helpers: IHttpRequestHelper['helpers'];
}

interface IStoredAuthPayload {
	headers?: Record<string, string>;
	qs?: Record<string, string>;
	expiresAt?: number;
}

const MAX_REDIRECTS = 5;
const REDIRECT_STATUS_CODES = new Set([301, 302, 303, 307, 308]);

function getValueByPath(source: unknown, path: string): unknown {
	if (!path) return source;
	const keys = path
		.split('.')
		.map((k) => k.trim())
		.filter(Boolean);
	let current: unknown = source;
	for (const key of keys) {
		if (current === null || current === undefined || typeof current !== 'object') {
			return undefined;
		}
		current = (current as Record<string, unknown>)[key];
	}
	return current;
}

function interpolateString(input: string, vars: Record<string, string>): string {
	return input.replace(/\{\{\s*(username|password|secretToken|csrfToken)\s*\}\}/g, (match, key) =>
		vars[key] !== undefined ? vars[key] : match,
	);
}

function interpolateDeep(value: unknown, vars: Record<string, string>): unknown {
	if (typeof value === 'string') return interpolateString(value, vars);
	if (Array.isArray(value)) return value.map((item) => interpolateDeep(item, vars));
	if (value && typeof value === 'object') {
		const out: IDataObject = {};
		for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
			out[interpolateString(k, vars)] = interpolateDeep(v, vars) as IDataObject;
		}
		return out;
	}
	return value;
}

function parseJsonObject(raw: unknown): IDataObject {
	if (!raw) return {};
	if (typeof raw === 'object' && !Array.isArray(raw)) return raw as IDataObject;
	if (typeof raw === 'string') {
		const trimmed = raw.trim();
		if (!trimmed) return {};
		try {
			const parsed = JSON.parse(trimmed);
			if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
				return parsed as IDataObject;
			}
		} catch {
			return {};
		}
	}
	return {};
}

function parseBody(body: unknown): unknown {
	if (typeof body !== 'string') return body;
	const trimmed = body.trim();
	if (!trimmed) return '';
	try {
		return JSON.parse(trimmed);
	} catch {
		return trimmed;
	}
}

function findHeader(
	headers: Record<string, string | string[] | undefined>,
	targetName: string,
): string | undefined {
	const target = targetName.trim().toLowerCase();
	if (!target) return undefined;
	const key = Object.keys(headers).find((k) => k.toLowerCase() === target);
	if (!key) return undefined;
	const val = headers[key];
	return Array.isArray(val) ? val[0] : val;
}

function mergeCookies(
	cookieMap: Map<string, string>,
	rawSetCookie: string | string[] | undefined,
): void {
	const list = Array.isArray(rawSetCookie) ? rawSetCookie : rawSetCookie ? [rawSetCookie] : [];
	for (const line of list) {
		if (!line) continue;
		const parts = line.split(';').map((p) => p.trim());
		const first = parts[0];
		if (!first) continue;
		const eq = first.indexOf('=');
		if (eq <= 0) continue;
		const name = first.slice(0, eq).trim();
		const val = first.slice(eq + 1).trim();

		let deleted = false;
		for (const attr of parts.slice(1)) {
			const lower = attr.toLowerCase();
			if (lower.startsWith('max-age=')) {
				const n = Number(lower.slice('max-age='.length));
				if (Number.isFinite(n) && n <= 0) deleted = true;
			} else if (lower.startsWith('expires=')) {
				const d = Date.parse(attr.slice('expires='.length));
				if (Number.isFinite(d) && d <= Date.now()) deleted = true;
			}
		}

		if (deleted || val === '' || val.toLowerCase() === 'deleted') {
			cookieMap.delete(name);
		} else {
			cookieMap.set(name, val);
		}
	}
}

function serializeCookies(cookieMap: Map<string, string>, allowlistRaw?: string): string {
	const allow = allowlistRaw
		? new Set(
				allowlistRaw
					.split(',')
					.map((s) => s.trim())
					.filter(Boolean),
			)
		: undefined;
	const pairs: string[] = [];
	for (const [k, v] of cookieMap.entries()) {
		if (allow && allow.size > 0 && !allow.has(k)) continue;
		pairs.push(`${k}=${v}`);
	}
	return pairs.join('; ');
}

function getCookieValue(
	cookieMap: Map<string, string>,
	name: string,
	urlDecode = true,
): string | undefined {
	const target = name.trim();
	if (!target) return undefined;
	let val = cookieMap.get(target);
	if (val === undefined) {
		const lower = target.toLowerCase();
		for (const [k, v] of cookieMap.entries()) {
			if (k.toLowerCase() === lower) {
				val = v;
				break;
			}
		}
	}
	if (val === undefined) return undefined;
	if (!urlDecode) return val;
	try {
		return decodeURIComponent(val);
	} catch {
		return val;
	}
}

async function performHttpLoginAuth(
	helpers: IHttpRequestHelper['helpers'],
	credentials: ICredentialDataDecryptedObject,
): Promise<IResolvedWebSocketAuth> {
	const authType = (credentials.authType as string) || 'bearer';
	const loginMethod = ((credentials.loginMethod as string) || 'POST') as IHttpRequestMethods;
	const bodyContentType = (credentials.bodyContentType as string) || 'json';
	const skipSsl = Boolean(credentials.skipSslCertificateValidation);
	const followRedirects = Boolean(credentials.followRedirects);

	const vars: Record<string, string> = {
		username: (credentials.username as string) || '',
		password: (credentials.password as string) || '',
		secretToken: (credentials.secretToken as string) || '',
		csrfToken: '',
	};

	const cookieMap = new Map<string, string>();

	if (credentials.enablePreLogin && credentials.preLoginEndpoint) {
		const preUrl = interpolateString((credentials.preLoginEndpoint as string).trim(), vars);
		const preResp = await helpers.httpRequest({
			method: 'GET',
			url: preUrl,
			returnFullResponse: true,
			disableFollowRedirect: true,
			ignoreHttpStatusErrors: true,
			skipSslCertificateValidation: skipSsl,
		});
		const preHeaders = (preResp.headers || {}) as Record<string, string | string[] | undefined>;
		mergeCookies(cookieMap, preHeaders['set-cookie']);

		const src = (credentials.preLoginCsrfSource as string) || 'none';
		const key = ((credentials.preLoginCsrfKey as string) || '').trim();
		let csrf: string | undefined;
		if (src === 'cookie') {
			csrf = getCookieValue(cookieMap, key, credentials.preLoginCsrfUrlDecode !== false);
		} else if (src === 'header') {
			csrf = findHeader(preHeaders, key);
		} else if (src === 'bodyJson') {
			const val = getValueByPath(parseBody(preResp.body), key);
			csrf = val !== undefined && val !== null ? String(val).trim() : undefined;
		} else if (src === 'bodyRegex' && key) {
			const text = typeof preResp.body === 'string' ? preResp.body : JSON.stringify(preResp.body ?? '');
			const m = new RegExp(key).exec(text);
			csrf = (m?.[1] ?? m?.[0])?.trim();
		}
		if (csrf) vars.csrfToken = csrf;
	}

	const loginUrl = interpolateString(((credentials.loginEndpoint as string) || '').trim(), vars);
	const interpolatedHeaders = interpolateDeep(parseJsonObject(credentials.headers), vars) as IDataObject;
	const interpolatedBody = interpolateDeep(parseJsonObject(credentials.jsonBody), vars) as IDataObject;

	const reqHeaders: IDataObject = { ...interpolatedHeaders };
	if (cookieMap.size > 0 && !Object.keys(reqHeaders).some((k) => k.toLowerCase() === 'cookie')) {
		reqHeaders.Cookie = serializeCookies(cookieMap);
	}
	if (
		credentials.loginBasicAuth &&
		!Object.keys(reqHeaders).some((k) => k.toLowerCase() === 'authorization')
	) {
		reqHeaders.Authorization = `Basic ${Buffer.from(`${vars.username}:${vars.password}`, 'utf8').toString('base64')}`;
	}

	const buildOpts = (
		url: string,
		method: IHttpRequestMethods,
		hdrs: IDataObject,
		withBody: boolean,
	): IHttpRequestOptions => {
		const opts: IHttpRequestOptions = {
			method,
			url,
			headers: { ...hdrs },
			returnFullResponse: true,
			disableFollowRedirect: true,
			ignoreHttpStatusErrors: true,
			skipSslCertificateValidation: skipSsl,
		};
		if (withBody && method !== 'GET') {
			if (bodyContentType === 'json') {
				opts.body = interpolatedBody;
				opts.json = true;
			} else {
				const form = new URLSearchParams();
				for (const [k, v] of Object.entries(interpolatedBody)) {
					if (v !== undefined && v !== null) form.append(k, String(v));
				}
				if (!Object.keys(opts.headers!).some((k) => k.toLowerCase() === 'content-type')) {
					opts.headers!['Content-Type'] = 'application/x-www-form-urlencoded';
				}
				opts.body = form.toString();
				opts.json = false;
			}
		}
		return opts;
	};

	let currentUrl = loginUrl;
	let currentMethod = loginMethod;
	let withBody = true;
	let response = await helpers.httpRequest(buildOpts(currentUrl, currentMethod, reqHeaders, withBody));
	let respHeaders = (response.headers || {}) as Record<string, string | string[] | undefined>;
	mergeCookies(cookieMap, respHeaders['set-cookie']);

	if (followRedirects) {
		for (let hop = 0; hop < MAX_REDIRECTS; hop++) {
			const status = Number(response.statusCode);
			const location = findHeader(respHeaders, 'location');
			if (!REDIRECT_STATUS_CODES.has(status) || !location) break;

			currentUrl = new URL(location, currentUrl).toString();
			if (status === 301 || status === 302 || status === 303) {
				currentMethod = 'GET';
				withBody = false;
			}
			const nextHdrs: IDataObject = { ...interpolatedHeaders };
			if (cookieMap.size > 0) nextHdrs.Cookie = serializeCookies(cookieMap);
			response = await helpers.httpRequest(buildOpts(currentUrl, currentMethod, nextHdrs, withBody));
			respHeaders = (response.headers || {}) as Record<string, string | string[] | undefined>;
			mergeCookies(cookieMap, respHeaders['set-cookie']);
		}
	}

	const parsedBody = parseBody(response.body);
	const rawText = typeof response.body === 'string' ? response.body : JSON.stringify(response.body ?? '');

	const headers: Record<string, string> = {};
	const queryParams: Array<{ name: string; value: string }> = [];

	if (authType === 'cookie' || authType === 'cookieCsrf') {
		const cookieStr = serializeCookies(cookieMap, (credentials.cookieAllowlist as string) || '');
		if (!cookieStr) {
			throw new Error(`HTTP Login Auth failed: no cookies returned (status ${response.statusCode})`);
		}
		headers.Cookie = cookieStr;

		if (authType === 'cookieCsrf') {
			const csrfSource = (credentials.csrfSource as string) || 'cookie';
			const csrfKey = ((credentials.csrfKey as string) || 'XSRF-TOKEN').trim();
			const csrfHeaderName = ((credentials.csrfHeaderName as string) || 'X-XSRF-TOKEN').trim();
			let csrfVal: string | undefined;
			if (csrfSource === 'preLogin') csrfVal = vars.csrfToken || undefined;
			else if (csrfSource === 'cookie') {
				csrfVal = getCookieValue(cookieMap, csrfKey, credentials.csrfUrlDecode !== false);
			} else if (csrfSource === 'header') csrfVal = findHeader(respHeaders, csrfKey);
			else if (csrfSource === 'bodyJson') {
				const v = getValueByPath(parsedBody, csrfKey);
				csrfVal = v !== undefined && v !== null ? String(v).trim() : undefined;
			} else if (csrfSource === 'bodyRegex' && csrfKey) {
				const m = new RegExp(csrfKey).exec(rawText);
				csrfVal = (m?.[1] ?? m?.[0])?.trim();
			}
			if (csrfVal) headers[csrfHeaderName] = csrfVal;
		}
	} else {
		const tokenSource = (credentials.tokenSource as string) || 'body';
		let rawToken: unknown;
		if (tokenSource === 'header') {
			rawToken = findHeader(respHeaders, (credentials.tokenResponseHeader as string) || 'authorization');
		} else if (tokenSource === 'bodyRegex') {
			const pattern = ((credentials.tokenRegex as string) || '').trim();
			if (pattern) {
				const m = new RegExp(pattern).exec(rawText);
				rawToken = (m?.[1] ?? m?.[0])?.trim();
			}
		} else {
			rawToken = getValueByPath(parsedBody, ((credentials.tokenPath as string) || '').trim());
		}

		const token =
			typeof rawToken === 'string'
				? rawToken.trim()
				: typeof rawToken === 'number'
					? String(rawToken)
					: '';
		if (!token) {
			throw new Error(`HTTP Login Auth failed: no token found (status ${response.statusCode})`);
		}

		if ((credentials.sendTokenIn as string) === 'query') {
			queryParams.push({
				name: ((credentials.queryParamName as string) || 'access_token').trim(),
				value: token,
			});
		} else {
			const hdrName = ((credentials.headerName as string) || 'Authorization').trim();
			const prefix = ((credentials.tokenPrefix as string) ?? 'Bearer').trim();
			const hdrVal =
				prefix && !token.toLowerCase().startsWith(`${prefix.toLowerCase()} `)
					? `${prefix} ${token}`
					: token;
			headers[hdrName] = hdrVal;
		}
	}

	const extraMap = parseJsonObject(credentials.extraAuthHeadersMap);
	for (const [hdrName, path] of Object.entries(extraMap)) {
		if (!hdrName || typeof path !== 'string') continue;
		const val = getValueByPath(parsedBody, path);
		if (val !== undefined && val !== null && String(val).trim() !== '') {
			headers[hdrName] = String(val).trim();
		}
	}

	return { headers, queryParams };
}

export async function resolveWebSocketAuth(
	ctx: IAuthContext,
	options: {
		authentication: string;
		nodeCredentialType?: string;
		genericAuthType?: string;
		itemIndex?: number;
		forceRefresh?: boolean;
	},
): Promise<IResolvedWebSocketAuth> {
	const { authentication, nodeCredentialType, genericAuthType, itemIndex, forceRefresh } = options;

	if (!authentication || authentication === 'none') {
		return { headers: {}, queryParams: [] };
	}

	const credentialType =
		authentication === 'predefinedCredentialType' ? nodeCredentialType : genericAuthType;

	if (!credentialType) {
		return { headers: {}, queryParams: [] };
	}

	const credentials =
		itemIndex !== undefined
			? await ctx.getCredentials(credentialType, itemIndex)
			: await ctx.getCredentials(credentialType);

	if (!credentials) {
		return { headers: {}, queryParams: [] };
	}

	const headers: Record<string, string> = {};
	const queryParams: Array<{ name: string; value: string }> = [];

	// 1. HTTP Login Auth API (from n8n-nodes-http-login-auth)
	if (credentialType === 'httpLoginAuthApi' || 'authPayload' in credentials) {
		let usedCached = false;
		if (!forceRefresh && typeof credentials.authPayload === 'string' && credentials.authPayload) {
			try {
				const parsed = JSON.parse(credentials.authPayload) as IStoredAuthPayload;
				const notExpired = !parsed.expiresAt || parsed.expiresAt > Date.now();
				if (notExpired) {
					if (parsed.headers) {
						Object.assign(headers, parsed.headers);
					}
					if (parsed.qs) {
						for (const [k, v] of Object.entries(parsed.qs)) {
							queryParams.push({ name: k, value: String(v) });
						}
					}
					usedCached =
						Object.keys(headers).length > 0 || queryParams.length > 0;
				}
			} catch {
				usedCached = false;
			}
		}

		if (!usedCached && credentials.loginEndpoint) {
			return performHttpLoginAuth(ctx.helpers, credentials);
		}
		return { headers, queryParams };
	}

	// 2. Built-in Generic Credentials
	if (credentialType === 'httpHeaderAuth') {
		if (credentials.name && credentials.value !== undefined) {
			headers[String(credentials.name)] = String(credentials.value);
		}
		return { headers, queryParams };
	}

	if (credentialType === 'httpBearerAuth') {
		if (credentials.token) {
			headers.Authorization = `Bearer ${String(credentials.token)}`;
		}
		return { headers, queryParams };
	}

	if (credentialType === 'httpBasicAuth') {
		const user = String(credentials.user ?? '');
		const pass = String(credentials.password ?? '');
		headers.Authorization = `Basic ${Buffer.from(`${user}:${pass}`, 'utf8').toString('base64')}`;
		return { headers, queryParams };
	}

	if (credentialType === 'httpQueryAuth') {
		if (credentials.name && credentials.value !== undefined) {
			queryParams.push({ name: String(credentials.name), value: String(credentials.value) });
		}
		return { headers, queryParams };
	}

	if (credentialType === 'httpCustomAuth') {
		const custom = parseJsonObject(credentials.json);
		if (custom.headers && typeof custom.headers === 'object') {
			for (const [k, v] of Object.entries(custom.headers as IDataObject)) {
				if (v !== undefined && v !== null) headers[k] = String(v);
			}
		}
		if (custom.qs && typeof custom.qs === 'object') {
			for (const [k, v] of Object.entries(custom.qs as IDataObject)) {
				if (v !== undefined && v !== null) queryParams.push({ name: k, value: String(v) });
			}
		}
		return { headers, queryParams };
	}

	// 3. OAuth2 credentials
	const oauthData = credentials.oauthTokenData as IDataObject | undefined;
	if (oauthData && typeof oauthData.access_token === 'string' && oauthData.access_token) {
		const tokenType =
			typeof oauthData.token_type === 'string' && oauthData.token_type
				? oauthData.token_type
				: 'Bearer';
		headers.Authorization = `${tokenType} ${oauthData.access_token}`;
		return { headers, queryParams };
	}

	// 4. Fallback for other custom credentials (e.g. legacy websocketsApi or API key credentials)
	if (typeof credentials.cookie === 'string' && credentials.cookie) {
		headers.Cookie = credentials.cookie;
	}
	if (typeof credentials.accessToken === 'string' && credentials.accessToken) {
		headers.Authorization = `Bearer ${credentials.accessToken}`;
	} else if (typeof credentials.token === 'string' && credentials.token) {
		headers.Authorization = `Bearer ${credentials.token}`;
	} else if (typeof credentials.apiKey === 'string' && credentials.apiKey) {
		headers.Authorization = `Bearer ${credentials.apiKey}`;
	}

	return { headers, queryParams };
}
