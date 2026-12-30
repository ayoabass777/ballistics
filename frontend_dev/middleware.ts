import { clerkMiddleware, createRouteMatcher } from "@clerk/nextjs/server"
import { NextResponse } from "next/server"
import { betaHome } from "@/lib/beta-navigation"

const isProtectedRoute = createRouteMatcher([
  "/dashboard(.*)",
  "/onboarding(.*)",
  "/account(.*)",
  "/billing(.*)",
  "/discover(.*)",
  "/matches(.*)",
  "/standouts(.*)",
  "/match(.*)",
  "/saved(.*)",
  "/settings(.*)",
])

// Signed-in members skip the public welcome page and land on their beta home.
const isEntryRoute = createRouteMatcher(["/", "/welcome"])

export default clerkMiddleware(async (auth, req) => {
  if (isEntryRoute(req)) {
    const { userId } = await auth()
    if (userId) return NextResponse.redirect(new URL(betaHome(), req.url))
  }
  if (isProtectedRoute(req)) {
    await auth.protect()
  }
})

export const config = {
  matcher: [
    // Skip Next internals and static files, run on everything else.
    "/((?!_next|[^?]*\\.(?:html?|css|js(?!on)|jpg|jpeg|png|gif|svg|ttf|woff2?|ico|csv|docx?|xlsx?|zip|webmanifest)).*)",
    // Always run for API routes.
    "/(api|trpc)(.*)",
  ],
}
