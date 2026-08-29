# Challenge workspace

Write your test here: `my-test.test.ts`

Tag every test with `@challenge`:

```ts
import { describe, it, expect } from 'vitest'
import { post, get } from '../helpers/api.js'
import { pollUntil, sleep } from '../helpers/poll.js'
import { v4 as uuid } from 'uuid'

describe('Challenge — find the bug', () => {
  it('something is wrong with the system @challenge', async () => {
    // your test here
  })
})
```

Run your test:

```bash
npx vitest run tests/challenge/my-test.test.ts
```

When ready: `npm run challenge:reveal`
