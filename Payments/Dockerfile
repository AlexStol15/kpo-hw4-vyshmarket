FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY Payments/Payments.csproj Payments/
RUN dotnet restore Payments/Payments.csproj
COPY Payments/ Payments/
COPY Messaging/ Messaging/
RUN dotnet publish Payments/Payments.csproj -c Release --no-restore -o /app/publish

FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /app/publish .
ENV ASPNETCORE_HTTP_PORTS=8080
EXPOSE 8080
ENTRYPOINT ["dotnet", "Payments.dll"]

