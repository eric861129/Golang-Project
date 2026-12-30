# 3. The SSRF check runs at connect time

**Context.** Users choose the URLs that the relay calls from inside our network. Without protection, an endpoint like `http://169.254.169.254/` makes the relay read cloud credentials.

**Decision.** The HTTP client checks the resolved IP address in `net.Dialer.Control`, immediately before the socket connects, and only allows globally routable addresses. Redirects are not followed and proxies are not used. The check at registration only exists to give users an early error.

**Why not check the host name at registration?** Because DNS can answer with a public address then and a private one later (DNS rebinding). Resolving first and connecting afterwards has the same gap, only smaller.

**Consequences.** Receivers on private networks cannot be reached while the protection is on. One setting turns it off for local development and logs a warning. Running the relay in a network segment with restricted egress is still a good second layer.
