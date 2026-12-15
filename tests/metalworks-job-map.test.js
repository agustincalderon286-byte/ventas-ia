import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { runInNewContext } from "node:vm";

const source = readFileSync(new URL("../public/metalworks-crm/job-map.js", import.meta.url), "utf8");

// The map script is one closure; pull out the pieces that decide colors and routes.
function mapFunctions(names) {
  const body = names.map(name => {
    const start = source.search(new RegExp("^  function " + name + "[(]", "m"));
    assert.notEqual(start, -1, name);
    return source.slice(start, source.indexOf("\n  }\n", start) + 4);
  }).join("\n");
  const shopBase = { address: "2059 Desplaines St, Blue Island, IL" };
  return runInNewContext(`${body}\n({${names.join(",")}})`, { URLSearchParams, shopBase, MAX_ROUTE_STOPS: 9 });
}

const { getItemKind, buildRouteUrl } = mapFunctions(["getAddress", "getItemKind", "buildRouteUrl"]);

test("each pin color follows what the appointment is", () => {
  assert.equal(getItemKind({ appointmentType: "estimate_visit" }), "visit");
  assert.equal(getItemKind({ appointmentType: "job" }), "job");
  assert.equal(getItemKind({ appointmentType: "followup" }), "followup");
  assert.equal(getItemKind({}), "visit");
});

test("the day's route starts at the shop, follows the visit order and skips follow-up calls", () => {
  const stop = (query, appointmentType = "estimate_visit") => ({ appointmentType, mapPoint: { lat: 1, lng: 1, query } });
  const url = new URL(buildRouteUrl([stop("A St"), stop("Call only", "followup"), stop("B St", "job"), { appointmentType: "job" }]));
  assert.equal(url.origin + url.pathname, "https://www.google.com/maps/dir/");
  assert.equal(url.searchParams.get("origin"), "2059 Desplaines St, Blue Island, IL");
  assert.equal(url.searchParams.get("waypoints"), "A St");
  assert.equal(url.searchParams.get("destination"), "B St");
  assert.equal(buildRouteUrl([stop("Call", "followup")]), "", "a day with only calls has no route");
});

test("the map page is in Spanish and loads its own styles", () => {
  const html = readFileSync(new URL("../private/metalworks-job-map.html", import.meta.url), "utf8");
  assert.match(html, /<h1>Mapa de trabajos<\/h1>/);
  assert.match(html, /job-map\.css\?v=/);
  assert.doesNotMatch(html, /Back to CRM|Job Map|Schedule/);
});
