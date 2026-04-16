import httpx

class Scrapper:
    def __init__(self, url: str):
        self.url = url

    async def get_data(self) -> str:
        try:
            async with httpx.AsyncClient() as client:
                response = await client.get(self.url)
                response.raise_for_status()
                return response.text
        except httpx.RequestError as e:
            print(f"An error occurred while requesting {self.url}: {e}")
            return ""
        except httpx.HTTPStatusError as e:
            print(f"HTTP error occurred: {e}")
            return "" 