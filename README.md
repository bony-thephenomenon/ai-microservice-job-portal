# HireHeaven

**A production-deployed, microservices-based job portal** — built to explore how a modern hiring platform is actually architected: independently deployable services, async event-driven communication, and the operational realities of running distributed systems on real cloud infrastructure.

🔗 **Live app:** [ai-microservice-job-portal.vercel.app](https://ai-microservice-job-portal-git-main-bony-biswas-projects.vercel.app)
🔗 **Repository:** [github.com/bony-thephenomenon/ai-microservice-job-portal](https://github.com/bony-thephenomenon/ai-microservice-job-portal)

> Note: backend services run on Render's free tier, which spins down after inactivity. The first request after idle time can take 30–50 seconds to wake up — this is a hosting-tier characteristic, not an application bug (see [Engineering Deep Dives](#engineering-deep-dives) below for how this was diagnosed and mitigated).

---

## What this project demonstrates

This isn't a CRUD tutorial project — it's five independently deployable backend services, each with their own database access, own Docker image, and own deployment lifecycle, communicating over REST and an event bus. Building and deploying it surfaced real distributed-systems problems (message delivery guarantees, service discovery across environments, host-level network restrictions, silent connection drops) that don't show up in a monolith, and this README documents how each one was diagnosed and solved.

---

## Architecture

```mermaid
graph TD
    FE["Next.js Frontend (Vercel)"]

    FE -->|REST| AUTH["Auth Service :5000"]
    FE -->|REST| USER["User Service :5002"]
    FE -->|REST| JOB["Job Service :5003"]
    FE -->|REST| PAY["Payment Service :5004"]
    FE -->|REST| UTILS["Utils Service :5001"]

    AUTH --> DB[(Neon PostgreSQL)]
    USER --> DB
    JOB --> DB
    PAY --> DB

    AUTH --> REDIS[(Redis - password reset tokens)]

    AUTH -->|publish| KAFKA{{Kafka - send-mail topic}}
    JOB -->|publish| KAFKA
    KAFKA -->|consume| UTILS

    UTILS --> RESEND[Resend - transactional email]
    UTILS --> CLOUDINARY[Cloudinary - resume storage]
    UTILS --> GEMINI[Gemini AI - career guidance / ATS scoring]

    PAY --> RAZORPAY[Razorpay - payments]

    USER -.->|resume upload proxy| UTILS
    JOB -.->|resume upload proxy| UTILS
    AUTH -.->|resume upload proxy| UTILS
```

**Why microservices, not a monolith?** Each service owns a distinct responsibility and can be deployed, scaled, and debugged independently — `payment` can be redeployed without touching `auth`; a spike in resume uploads only needs `utils` to scale, not the whole app. The tradeoff, deliberately taken on for the learning value: more networking surface area, more places for a request to fail, and no shared in-memory state — every cross-service interaction has to be explicit (REST call or Kafka event), which is exactly what makes this a useful architecture to have actually operated, not just diagrammed.

---

## Tech Stack

| Layer | Technology | Why |
|---|---|---|
| Frontend | Next.js 16 (App Router), TypeScript, Tailwind, shadcn/ui | Server + client components, fast iteration |
| Backend | Node.js, Express, TypeScript | Consistent language across the stack |
| Database | Neon (serverless PostgreSQL), raw SQL via `@neondatabase/serverless` | No ORM overhead; each service owns its own tables in a shared instance |
| Cache / Sessions | Redis (Render Key Value) | Password-reset token storage with TTL |
| Messaging | Apache Kafka (Aiven, SASL_SSL) | Decouples password-reset requests from email delivery |
| Email | Resend (HTTP API) | Swapped from Gmail SMTP — see [Engineering Deep Dives](#engineering-deep-dives) |
| File storage | Cloudinary | Resume PDFs, `resource_type: raw` |
| Payments | Razorpay | Order creation + HMAC signature verification |
| AI | Google Gemini (`gemini-3.5-flash`) | Career path suggestions, ATS resume scoring |
| Auth | JWT + bcrypt | Stateless auth across services |
| Containerization | Docker (multi-stage builds), Docker Compose | Local parity with production |
| Deployment | Render (Blueprint via `render.yaml`) — backend; Vercel — frontend | Infra-as-code, one-command service provisioning |
| Uptime | UptimeRobot | Keeps the Kafka consumer's long-lived connection alive on a free-tier host |

---

## Features

**Jobseekers**
- Registration, JWT login, forgot-password (async email via Kafka)
- Resume upload/download with correct filename + content-type handling
- Browse and apply to jobs
- AI-generated ATS resume score + improvement suggestions (Gemini, multimodal PDF input)
- AI career path guidance based on listed skills
- Premium subscription via Razorpay — subscribed applicants are ranked first in recruiter views

**Recruiters**
- Post and manage job listings
- View applicants per job, sorted by subscription status
- View/download applicant resumes
- Update application status (Submitted / Hired / Rejected)

---

## Engineering Deep Dives

These are real production issues encountered and root-caused during deployment — not hypothetical "future improvements." Each one changed a decision in the final architecture.

### 1. Kafka consumer silently stopped processing messages in production
**Symptom:** password-reset emails stopped arriving, with no errors anywhere in application logs.
**Diagnosis:** Aiven's Kafka console showed the `mail-service-group` consumer offset had stalled while the topic kept receiving new messages (lag > 0). Traced this to Render's free-tier web services spinning down after ~15 minutes of *HTTP* inactivity — but the Kafka consumer is a persistent TCP connection, invisible to that idle detector. The service was being suspended mid-connection with zero indication in the logs.
**Fix:** external uptime pings (UptimeRobot, every 5 min) keep the service's HTTP layer "active" so Render never suspends it.
**What I'd do differently in production:** run the Kafka consumer as a dedicated background worker process, decoupled from the HTTP-serving web service entirely — the actual architecturally-correct fix, avoided here only due to free-tier hosting constraints.

### 2. Denormalized data snapshots going stale
The `applications` table stores its own copy of `resume` and `subscribed` at apply-time rather than joining live against `users` — a deliberate snapshot pattern ("this is what the applicant submitted for *this* job"). The bug: updating a resume or subscribing *after* applying never propagated back, so recruiters saw stale data. Fixed by adding cascade updates in the relevant controllers (`updateResume`, `paymentVerification`) so every existing application for that user stays in sync going forward, rather than patching the SQL by hand each time.

### 3. Gmail SMTP silently unreachable from Render
Password-reset emails hung indefinitely in production despite working locally. Root cause: Render's free tier blocks outbound traffic on SMTP ports 25/465/587 to prevent spam abuse — a platform policy, not a code issue. Migrated the email layer from `nodemailer`/SMTP to **Resend's HTTP API** (plain HTTPS, unaffected by the port block).

### 4. Cross-origin filename handling for resume downloads
Cloudinary-hosted PDFs downloaded with random public IDs instead of a real filename — the HTML `download` attribute is only a *hint* and browsers ignore it for cross-origin resources, falling back to the server's own headers. Solved by routing downloads through a small proxy endpoint in `utils` that sets `Content-Disposition` explicitly, giving full control over the delivered filename regardless of Cloudinary's own behavior.

### 5. Resend's SDK doesn't throw on API errors
`resend.emails.send()` returns `{ data, error }` as a normal object rather than rejecting a promise — a `try/catch` around it silently reports success even on a real failure. Fixed by explicitly checking the `error` field and throwing manually, so failures are actually caught and logged.

---

## Project Structure

```
job-portal/
├── frontend/              # Next.js app (Vercel)
├── services/
│   ├── auth/               # Registration, login, JWT, forgot-password, Kafka producer
│   ├── user/                # Profile, resume management, job applications
│   ├── job/                  # Job/company CRUD, recruiter dashboard, Kafka producer
│   ├── payment/           # Razorpay order + verification
│   └── utils/                # Kafka consumer, email (Resend), file uploads (Cloudinary), Gemini AI
├── docker-compose.yml     # Full local stack: 5 services + Kafka + Redis
└── render.yaml             # Render Blueprint — one-command backend deployment
```

Each service is independently containerized with its own multi-stage `Dockerfile` (TypeScript build stage → slim production runtime image).

---

## Running Locally

```bash
# 1. Start Kafka + Redis + all 5 services + frontend
docker compose up --build

# 2. Visit
http://localhost:3000
```

Requires a `.env` in each `services/*` folder (see `.env.example` in each) — needs a Neon Postgres connection string, and API keys for Cloudinary, Resend, Gemini, and Razorpay (test mode). Kafka and Redis run locally via Docker; no external accounts needed for local development.

---

## Deployment

- **Backend:** all 5 services + a managed Redis instance deploy together from a single `render.yaml` Blueprint on Render — one YAML file, one click, six provisioned resources.
- **Frontend:** Vercel, auto-deployed from the `frontend/` subdirectory on every push to `main`.
- **Kafka:** Aiven's free-tier managed Kafka (SASL_SSL), chosen specifically to avoid self-hosting a stateful broker on ephemeral free-tier compute.

---

## Known Limitations

- Resend's sandbox sender can only deliver to the account owner's own email until a custom domain is verified — acceptable for a demo, would need domain verification for real multi-user email delivery.
- Kafka consumer runs as part of the `utils` web service rather than a dedicated background worker (see [Deep Dive #1](#1-kafka-consumer-silently-stopped-processing-messages-in-production)).
- Free-tier hosting means occasional cold-start latency on first request after idle.

---

## Author

**Bony Biswas** — final-year ECE student, NIT Jamshedpur
[GitHub](https://github.com/bony-thephenomenon)