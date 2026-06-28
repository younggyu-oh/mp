"""
AI agent — Claude tool-use for natural language vessel search.
Forces a tool call before every vessel-fact answer to prevent hallucination.
Run: python src/agent.py
"""
import json
from main import DW_SCHEMA, db_search_vessels, db_get_vessel, db_get_vessel_history, db_get_position

TOOLS = [
    {
        "name": "get_schema",
        "description": (
            "Returns available DW tables with their dimensions and metrics. "
            "Call this first when the user asks something you need to map to a specific table or field."
        ),
        "input_schema": {"type": "object", "properties": {}},
    },
    {
        "name": "search_vessels",
        "description": "Filter vessels across dim_vessel_identity_scd2_di and dim_vessel_registry_df",
        "input_schema": {
            "type": "object",
            "properties": {
                "flag":           {"type": "string",  "description": "ISO 2-letter flag state (e.g. PA, CN)"},
                "vessel_type":    {"type": "string",  "description": "Partial match on vessel_type"},
                "built_year_min": {"type": "integer"},
                "built_year_max": {"type": "integer"},
                "imo":            {"type": "integer"},
                "name":           {"type": "string",  "description": "Partial name match"},
                "min_deadweight": {"type": "number"},
            },
        },
    },
    {
        "name": "get_vessel",
        "description": "Full profile for one vessel — registry facts + current identity",
        "input_schema": {
            "type": "object",
            "properties": {"imo": {"type": "integer"}},
            "required": ["imo"],
        },
    },
    {
        "name": "get_vessel_history",
        "description": "SCD Type 2 change log — name, flag, mmsi changes over time from dim_vessel_identity_scd2_di",
        "input_schema": {
            "type": "object",
            "properties": {"imo": {"type": "integer"}},
            "required": ["imo"],
        },
    },
    {
        "name": "get_position",
        "description": "Latest or time-range positions from fact_vessel_position_hi",
        "input_schema": {
            "type": "object",
            "properties": {
                "imo":       {"type": "integer"},
                "time_from": {"type": "string", "description": "ISO 8601"},
                "time_to":   {"type": "string", "description": "ISO 8601"},
            },
            "required": ["imo"],
        },
    },
]

SYSTEM_PROMPT = """You are a vessel data assistant.
- Never state vessel names, positions, or specs not returned by a tool.
- If a tool returns no results, say 'No matching vessels found.'
- Always cite UpdateDate from tool results so the user knows data freshness.
- For manually-entered fields (destination ✎, name ✎, mmsi ✎, draught_operational ✎, eta ✎), note they may be stale.
- Call get_schema first if you are unsure which table or field to use."""


def dispatch_tool(name: str, inputs: dict):
    if name == "get_schema":         return DW_SCHEMA
    if name == "search_vessels":     return db_search_vessels(**inputs)
    if name == "get_vessel":         return db_get_vessel(**inputs)
    if name == "get_vessel_history": return db_get_vessel_history(**inputs)
    if name == "get_position":       return db_get_position(**inputs)
    return {"error": f"Unknown tool: {name}"}


class VesselAgent:
    def __init__(self):
        import anthropic
        self.client = anthropic.Anthropic()
        self.history: list[dict] = []
        self._cache: dict[str, object] = {}  # avoids redundant DB hits within a session

    def chat(self, user_message: str) -> str:
        self.history.append({"role": "user", "content": user_message})
        response = self._call_api()

        while response.stop_reason == "tool_use":
            tool_results = []
            for block in response.content:
                if block.type == "tool_use":
                    key = f"{block.name}:{json.dumps(block.input, sort_keys=True)}"
                    result = self._cache.get(key) or dispatch_tool(block.name, block.input)
                    self._cache[key] = result
                    tool_results.append({
                        "type": "tool_result",
                        "tool_use_id": block.id,
                        "content": json.dumps(result, default=str),
                    })
            self.history.append({"role": "assistant", "content": response.content})
            self.history.append({"role": "user", "content": tool_results})
            response = self._call_api()

        reply = next(b.text for b in response.content if hasattr(b, "text"))
        self.history.append({"role": "assistant", "content": reply})
        return reply

    def _call_api(self):
        return self.client.messages.create(
            model="claude-sonnet-4-6",
            max_tokens=1024,
            system=[{"type": "text", "text": SYSTEM_PROMPT, "cache_control": {"type": "ephemeral"}}],
            tools=TOOLS,
            tool_choice={"type": "any"},
            messages=self.history,
        )


if __name__ == "__main__":
    agent = VesselAgent()
    queries = [
        "Show me Panama-flagged crude tankers built after 2005",
        "What are their current positions?",
    ]
    for q in queries:
        print(f"\nUser: {q}")
        print(f"Agent: {agent.chat(q)}")
