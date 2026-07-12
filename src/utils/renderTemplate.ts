// Replaces {{variableName}} placeholders in a template string
// with actual values from the payload object.
// Example: render("Hi {{name}}", { name: "Ankitha" }) → "Hi Ankitha"

export function renderTemplate(
  template: string,
  payload: Record<string, string>
): string {
  return template.replace(/\{\{(\w+)\}\}/g, (match, key) => {
    return payload[key] ?? match // if key not found, leave placeholder as-is
  })
}