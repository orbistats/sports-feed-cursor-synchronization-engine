# Security
Report vulnerabilities privately through GitHub security advisories. Do not open a public issue.

- The key is read from the environment, excluded from `repr`, and never logged.
- Redirects are refused so the key cannot be forwarded to another host.
- Plain HTTP is allowed only for localhost.
- Response size is capped; SQL uses bound parameters for values.
- The database holds feed data: restrict file permissions and follow your data licence.
