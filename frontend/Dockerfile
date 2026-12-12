FROM node:22-alpine
WORKDIR /app
COPY frontend/package.json ./package.json
RUN npm install
COPY frontend/ .
ARG VITE_API_URL=http://localhost:8000
ENV VITE_API_URL=$VITE_API_URL
CMD ["npm","run","dev"]
