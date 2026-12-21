package app.symposiumapp.twa;

import android.Manifest;
import android.app.Activity;
import android.content.Intent;
import android.content.pm.PackageManager;
import android.net.Uri;
import android.os.Bundle;
import android.webkit.*;
import android.widget.FrameLayout;

public class MainActivity extends Activity {
    private WebView web;
    private ValueCallback<Uri[]> scelta;
    private String originGeo;
    private GeolocationPermissions.Callback cbGeo;

    @Override
    protected void onCreate(Bundle b) {
        super.onCreate(b);
        FrameLayout root = new FrameLayout(this);
        root.setBackgroundColor(0xFF143B8F);
        web = new WebView(this);
        root.addView(web, new FrameLayout.LayoutParams(-1, -1));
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
                if (checkSelfPermission(Manifest.permission.ACCESS_FINE_LOCATION) == PackageManager.PERMISSION_GRANTED) {
                    cb.invoke(o, true, false);
                } else {
                    originGeo = o; cbGeo = cb;
                    requestPermissions(new String[]{Manifest.permission.ACCESS_FINE_LOCATION,
                            Manifest.permission.ACCESS_COARSE_LOCATION}, 8);
                }
            }
        });
        Uri d = getIntent() != null ? getIntent().getData() : null;
        web.loadUrl(d != null ? d.toString() : "https://symposiumapp.app/");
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
