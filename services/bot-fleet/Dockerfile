FROM node:20-alpine
RUN apk add --no-cache curl
WORKDIR /app
COPY package*.json ./
RUN npm install --omit=dev
COPY . .
EXPOSE 3002
HEALTHCHECK --interval=10s --timeout=5s --retries=3 CMD curl -f http://localhost:3002/health || exit 1
CMD ["node", "index.js"]
