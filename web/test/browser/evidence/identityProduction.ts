import { expect, type Page } from '@playwright/test'
import { fixtureCall } from '../identity'
import { requireLoopbackUrl } from './productionAssets'

export { fixtureCall }

const safeFixtureMessage = 'Browser fixture failed; sensitive diagnostics withheld'

function fixtureError(): Error {
  return new Error(safeFixtureMessage)
}

function requiredParameter(params: URLSearchParams, name: string): string {
  const value = params.get(name)
  if (!value) throw fixtureError()
  return value
}

function exactScope(scope: string): string[] {
  const values = scope.split(' ').filter(Boolean)
  if (values.length === 0 || values.join(' ') !== scope) throw fixtureError()
  if (new Set(values).size !== values.length) throw fixtureError()
  return values
}

/** Build the password-provider grant request strictly from the page's OAuth
 * parameters. In particular, the scope is the exact set the page requested;
 * this adapter never accepts a supplementary scope/grant argument. */
export function passwordProviderRequest(
  params: URLSearchParams,
  username: string,
  password: string,
): Record<string, unknown> {
  if (!username || !password) throw fixtureError()
  const resources = params.getAll('resource')
  if (resources.length === 0 || resources.some((value) => !value)) throw fixtureError()
  return {
    provider: 'password',
    client_id: requiredParameter(params, 'client_id'),
    redirect_uri: requiredParameter(params, 'redirect_uri'),
    response_type: requiredParameter(params, 'response_type'),
    scope: exactScope(requiredParameter(params, 'scope')),
    resource: resources,
    state: requiredParameter(params, 'state'),
    nonce: requiredParameter(params, 'nonce'),
    code_challenge: requiredParameter(params, 'code_challenge'),
    code_challenge_method: requiredParameter(params, 'code_challenge_method'),
    credential: { username, password },
  }
}

// The same password-provider adapter and exact code/state/issuer/PKCE inputs as
// the repository fixture, NOT Flutter Hosted Login. Playwright does not re-route
// a redirected document; explicitly navigate the unchanged callback URL so the
// source-bound production index is served instead of an old Vite HTML response.
export async function loginWithHeading(
  page: Page,
  username: string,
  hash: string,
  heading: string,
): Promise<string> {
  return fixtureCall(page.request, async () => {
    const password = process.env.AUDIT_WEB_PASSWORD
    if (!password) throw fixtureError()
    const idp = requireLoopbackUrl(process.env.SNAPLINK_IDP_URL ?? '', true)
    const hosted = requireLoopbackUrl(process.env.SNAPLINK_HOSTED_LOGIN_URL ?? '')
    let routeFailed!: (error: Error) => void
    const routeFailure = new Promise<never>((_resolve, reject) => { routeFailed = reject })
    // A route callback is asynchronous and outside the caller's try/catch.
    // Settle the login race safely; never throw a request error from the route.
    void routeFailure.catch(() => {})
    let callbackReady!: (callback: string) => void
    const callbackUrl = new Promise<string>((resolve) => { callbackReady = resolve })
    await page.route(`${hosted.toString()}**`, async (route) => {
      try {
        await fixtureCall(page.request, async () => {
          const params = new URL(route.request().url()).searchParams
          const response = await page.request.post(`${idp.origin}/auth/login`, {
            data: passwordProviderRequest(params, username, password),
          })
          expect(response.status()).toBe(200)
          const grant = await response.json() as { code: string; state: string; iss: string }
          if (!grant.code || !grant.state || !grant.iss) throw fixtureError()
          const callback = new URL(requiredParameter(params, 'redirect_uri'))
          callback.searchParams.set('code', grant.code)
          callback.searchParams.set('state', grant.state)
          callback.searchParams.set('iss', grant.iss)
          await route.fulfill({
            status: 200,
            contentType: 'text/html',
            body: '<!doctype html><title>Authorization adapter</title>',
          })
          callbackReady(callback.toString())
        })
      } catch {
        routeFailed(fixtureError())
        try { await fixtureCall(page.request, () => route.abort('failed')) } catch { /* Never expose callback diagnostics. */ }
      }
    })
    const tokenResponse = fixtureCall(page.request, () => page.waitForResponse((response) =>
      new URL(response.url()).pathname.endsWith('/token') && response.request().method() === 'POST'))
    void tokenResponse.catch(() => {})
    const journey = (async () => {
      await page.goto(`/${hash}`)
      await page.getByRole('button', { name: '使用 Snaplink 登录', exact: true }).click()
      const callback = await callbackUrl
      await page.waitForURL((url) =>
        url.origin === hosted.origin && url.pathname === hosted.pathname, { waitUntil: 'load' })
      await page.goto(callback)
      const response = await tokenResponse
      expect(response.status()).toBe(200)
      const body = await response.json() as { access_token: string }
      await expect(page.getByRole('heading', { name: heading, exact: true })).toBeVisible()
      return body.access_token
    })()
    return Promise.race([journey, routeFailure])
  })
}
