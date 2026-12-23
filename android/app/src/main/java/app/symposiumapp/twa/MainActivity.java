package app.symposiumapp.twa;

import android.Manifest;
import android.app.Activity;
import android.content.Intent;
import android.content.pm.PackageManager;
import android.net.Uri;
import android.os.Bundle;
import android.webkit.*;
import android.widget.FrameLayout;
import android.widget.ImageView;
import android.widget.LinearLayout;
import android.widget.TextView;
import android.graphics.Typeface;
import android.os.Handler;
import android.os.Looper;
import android.view.Gravity;
import android.view.View;

public class MainActivity extends Activity {
    private WebView web;
    private ValueCallback<Uri[]> scelta;
    private String originGeo;
    private GeolocationPermissions.Callback cbGeo;
    private LinearLayout splash;

    @Override
    protected void onCreate(Bundle b) {
        super.onCreate(b);
        FrameLayout root = new FrameLayout(this);
        root.setBackgroundColor(0xFF143B8F);
        web = new WebView(this);
        root.addView(web, new FrameLayout.LayoutParams(-1, -1));
        splash = new LinearLayout(this);
        splash.setOrientation(LinearLayout.VERTICAL);
        splash.setGravity(Gravity.CENTER);
        splash.setBackgroundColor(0xFF143B8F);
        ImageView logo = new ImageView(this);
        logo.setImageResource(R.mipmap.ic_launcher);
        int dp = (int) (120 * getResources().getDisplayMetrics().density);
        splash.addView(logo, new LinearLayout.LayoutParams(dp, dp));
        TextView nome = new TextView(this);
        nome.setText("Symposium");
        nome.setTextColor(0xFFFFD04D);
        nome.setTextSize(28);
        nome.setTypeface(Typeface.SERIF, Typeface.BOLD);
        nome.setGravity(Gravity.CENTER);
        splash.addView(nome, new LinearLayout.LayoutParams(-2, -2));
        root.addView(splash, new FrameLayout.LayoutParams(-1, -1));
        new Handler(Looper.getMainLooper()).postDelayed(this::nascondiSplash, 12000);
        setContentView(root);
        root.setOnApplyWindowInsetsListener((v, i) -> {
            v.setPadding(i.getSystemWindowInsetLeft(), i.getSystemWindowInsetTop(),
                    i.getSystemWindowInsetRight(), i.getSystemWindowInsetBottom());
            return i;
        });
        WebSettings s = web.getSettings();
        s.setJavaScriptEnabled(true);
        s.setDomStorageEnabled(true);
        s.setGeolocationEnabled(true);
        s.setUserAgentString(s.getUserAgentString() + " SymposiumApp/1.0");
        CookieManager.getInstance().setAcceptThirdPartyCookies(web, true);
        web.setWebViewClient(new WebViewClient() {
            @Override
            public void onPageFinished(WebView v, String u) { nascondiSplash(); }
            @Override
            public void onReceivedError(WebView v, WebResourceRequest r, WebResourceError e) {
                if (r.isForMainFrame()) nascondiSplash();
            }
            @Override
            public boolean shouldOverrideUrlLoading(WebView v, WebResourceRequest r) {
                String h = r.getUrl().getHost();
                if (h != null && (h.equals("symposiumapp.app") || h.endsWith(".symposiumapp.app"))) return false;
                try { startActivity(new Intent(Intent.ACTION_VIEW, r.getUrl())); } catch (Exception e) { }
                return true;
            }
        });
        web.setWebChromeClient(new WebChromeClient() {
            @Override
            public boolean onShowFileChooser(WebView v, ValueCallback<Uri[]> cb, FileChooserParams p) {
                if (scelta != null) scelta.onReceiveValue(null);
                scelta = cb;
                try { startActivityForResult(p.createIntent(), 7); } catch (Exception e) { scelta = null; return false; }
                return true;
            }
            @Override
            public void onGeolocationPermissionsShowPrompt(String o, GeolocationPermissions.Callback cb) {
                if (checkSelfPermission(Manifest.permission.ACCESS_COARSE_LOCATION) == PackageManager.PERMISSION_GRANTED) {
                    cb.invoke(o, true, false);
                } else {
                    originGeo = o; cbGeo = cb;
                    requestPermissions(new String[]{Manifest.permission.ACCESS_COARSE_LOCATION}, 8);
                }
            }
        });
        Uri d = getIntent() != null ? getIntent().getData() : null;
        web.loadUrl(d != null ? d.toString() : "https://symposiumapp.app/");
    }

    private void nascondiSplash() {
        if (splash == null) return;
        final View sp = splash;
        splash = null;
        sp.animate().alpha(0f).setDuration(250).withEndAction(() -> sp.setVisibility(View.GONE));
    }

    @Override
    protected void onActivityResult(int q, int r, Intent data) {
        if (q == 7 && scelta != null) {
            scelta.onReceiveValue(WebChromeClient.FileChooserParams.parseResult(r, data));
            scelta = null;
        } else super.onActivityResult(q, r, data);
    }

    @Override
    public void onRequestPermissionsResult(int q, String[] p, int[] g) {
        if (q == 8 && cbGeo != null) {
            cbGeo.invoke(originGeo, g.length > 0 && g[0] == PackageManager.PERMISSION_GRANTED, false);
            cbGeo = null;
        }
    }

    @Override
    public void onBackPressed() {
        if (web.canGoBack()) web.goBack(); else super.onBackPressed();
    }
}
